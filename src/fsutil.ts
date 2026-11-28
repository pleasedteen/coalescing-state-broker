import { readdirSync, statSync } from 'node:fs';
import path from 'node:path';

/** Total size of all regular files below a directory (recursive). */
export function directoryBytes(dir: string): number {
  let total = 0;
  let entries;
  try {
    entries = readdirSync(dir, { withFileTypes: true });
  } catch {
    return 0;
  }
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    try {
      if (entry.isFile()) total += statSync(full).size;
      else if (entry.isDirectory()) total += directoryBytes(full);
    } catch {
      // A file may disappear between readdir and stat; ignore.
    }
  }
  return total;
}
