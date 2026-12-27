import { RE2 } from 're2-wasm';
import { check, RpcError } from './common.js';
import { status } from '@grpc/grpc-js';

type Predicate = (value: object) => boolean;
type Resource = 'image' | 'container' | 'lease';
interface Query {
  matches: Predicate;
  id?: string;
}

function fieldReader(path: string[], resource?: Resource) {
  if (resource === 'image') {
    if (path[0] === 'annotations') path.unshift('target');
    if (path[0] === 'target' && path[1] === 'mediatype') path[1] = 'mediaType';
  }
  // Label and annotation keys are literal, including dots and underscores.
  const map = path.findIndex(part => part === 'labels' || part === 'annotations');
  const parts = map < 0 ? path : [...path.slice(0, map + 1), path.slice(map + 1).join('.')];
  const aliases = parts.map((part, index) => map >= 0 && index > map ? part :
    part.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase()));
  const lowerKind = parts.length === 1 && parts[0] === 'kind';
  const optionalImage = resource === 'container' && parts.length === 1 && parts[0] === 'image';
  return (item: object): string | undefined => {
    let value: unknown = item;
    for (let i = 0; i < parts.length; i++) {
      if (value === null || typeof value !== 'object') return;
      let part = parts[i]!;
      if (!Object.hasOwn(value, part)) {
        if (part === aliases[i] || !Object.hasOwn(value, aliases[i]!)) return;
        part = aliases[i]!;
      }
      value = Reflect.get(value, part);
    }
    if (value == null || (optionalImage && value === '')) return;
    return lowerKind ? String(value).toLowerCase() : String(value);
  };
}

function parse(text: string, resource?: Resource): Query {
  if (!text) return { matches: () => true };
  let id: string | undefined;
  let pos = 0;
  const invalid = () => new RpcError(status.INVALID_ARGUMENT, 'Invalid filter at character ' + pos + ': ' + text);
  function skip() {
    while (/\s/.test(text[pos] ?? '')) pos++;
  }
  function token(key: boolean, regex = false) {
    skip();
    const start = pos;
    const quote = text[pos];
    if (quote === '"' || quote === "'" || quote === '`' || (regex && (quote === '/' || quote === '|'))) {
      pos++;
      while (pos < text.length && text[pos] !== quote) {
        if (text[pos] === '\\' && quote !== '`') pos++;
        pos++;
      }
      if (pos >= text.length) throw invalid();
      const value = text.slice(start + 1, pos++);
      if (quote === '"') {
        try {
          return JSON.parse('"' + value + '"') as string;
        } catch {
          throw invalid();
        }
      }
      return value.replaceAll('\\' + quote, quote);
    }
    const accept = key ? /[\w-]/ : /[^,\s]/;
    while (pos < text.length && accept.test(text[pos]!)) pos++;
    if (pos === start) throw invalid();
    return text.slice(start, pos);
  }
  const selectors: Predicate[] = [];
  do {
    const path = [token(true)];
    while (text[pos] === '.') {
      pos++;
      path.push(token(true));
    }
    skip();
    let op = text.slice(pos, pos + 2);
    let value = '';
    let pattern: RE2 | undefined;
    if (['==', '!=', '~='].includes(op)) {
      pos += 2;
      value = token(false, op === '~=');
      if (op === '~=') {
        try {
          pattern = new RE2(value, 'u');
        } catch {
          throw invalid();
        }
      }
    } else op = '';
    if (resource && op === '==' && path.length === 1 && path[0] === (resource === 'image' ? 'name' : 'id')) {
      id = value;
    }
    const read = fieldReader(path, resource);
    selectors.push(item => {
      const actual = read(item);
      if (pattern) return pattern.test(actual ?? '');
      if (op === '==') return actual === value;
      if (op === '!=') return (actual ?? '') !== value;
      return actual !== undefined;
    });
    skip();
    if (pos === text.length) break;
    if (text[pos++] !== ',') throw invalid();
  } while (true);
  return { matches: item => selectors.every(test => test(item)), id };
}

export function compileFilter(filters: string[] | string, resource?: Resource): Query {
  const list = typeof filters === 'string' ? [filters] : filters;
  check(list.reduce((size, s) => size + s.length + 1, 0) <= 65536, 'Filters are too large');
  if (list.length === 0) return { matches: () => true };
  if (list.length === 1) return parse(list[0]!, resource);
  // Different alternatives can select different keys. Keep the store's ordering and deduplication.
  const alternatives = list.map(text => parse(text, resource));
  return { matches: item => alternatives.some(query => query.matches(item)) };
}

export function filter(filters: string[] | string): Predicate {
  return compileFilter(filters).matches;
}
