import { RE2 } from 're2-wasm';
import { check, RpcError } from './common.js';
import { status } from '@grpc/grpc-js';

type Predicate = (value: object) => boolean;
function field(item: object, path: string[]): string | undefined {
  let obj: unknown = item;
  for (let i = 0; i < path.length; i++) {
    if (!obj || typeof obj !== 'object') return;
    const key = path.slice(i).join('.');
    if (Object.hasOwn(obj, key)) {
      const value = Reflect.get(obj, key);
      if (value == null) return;
      return i === 0 && key === 'kind' ? String(value).toLowerCase() : String(value);
    }
    if (i > 0 && (path[i - 1] === 'labels' || path[i - 1] === 'annotations')) return;
    const part = path[i]!.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());
    if (!Object.hasOwn(obj, part)) return;
    obj = Reflect.get(obj, part);
  }
  return obj == null ? undefined : String(obj);
}

function parse(text: string): Predicate {
  if (!text) return () => true;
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
    selectors.push(item => {
      const actual = field(item, path);
      if (pattern) return pattern.test(actual ?? '');
      if (op === '==') return actual === value;
      if (op === '!=') return (actual ?? '') !== value;
      return actual !== undefined;
    });
    skip();
    if (pos === text.length) break;
    if (text[pos++] !== ',') throw invalid();
  } while (true);
  return item => selectors.every(test => test(item));
}
export function filter(filters: string[] | string): Predicate {
  const list = typeof filters === 'string' ? [filters] : filters;
  check(list.reduce((size, s) => size + s.length + 1, 0) <= 65536, 'Filters are too large');
  const predicates = list.map(parse);
  return item => !predicates.length || predicates.some(test => test(item));
}
