import { existsSync, readFileSync, statSync } from "node:fs";
import { dirname, resolve } from "node:path";

// WHAT A SCRIPT HAS LOADED WITH IT: every import but those of types
// (`import type`, not `import { type X }`, which loads the file all the same)
// and those made only once they are asked for (`await import(...)`). On a phone each
// of them is some 6 to 40 times its size in memory, used or not, for as long as
// the page (or the worker) is up.
const IMPORTS =
	/(?:^|\n)\s*(?:import|export)\s+(type\s+)?[\s\w$*,{}]*?\s*(?:from\s*)?"([^"]+)"/g;
const COMMENTS = /^\s*\/\/.*$|\/\*[\S\s]*?\*\//gm;

// (A package by its name, a file by its path; a file of data - a style, a
// picture - not at all.)
const loadedWith = (file: string) => {
	const out: string[] = [];
	const source = readFileSync(file, "utf8").replaceAll(COMMENTS, "");
	for (const [, type, from] of source.matchAll(IMPORTS)) {
		if (type) {
			continue;
		}
		if (!from!.startsWith(".")) {
			out.push(from!);
			continue;
		}
		const path = resolve(dirname(file), from!);
		if (/\.tsx?$/.test(path) && existsSync(path) && statSync(path).isFile()) {
			out.push(path);
		}
	}
	return out;
};

const all = new Map<string, Map<string, string | undefined>>();
const loadedFrom = (from: string) => {
	let cameFrom = all.get(from);
	if (!cameFrom) {
		cameFrom = new Map([[from, undefined]]);
		for (const file of cameFrom.keys()) {
			if (file.startsWith("/")) {
				for (const next of loadedWith(file)) {
					if (!cameFrom.has(next)) {
						cameFrom.set(next, file);
					}
				}
			}
		}
		all.set(from, cameFrom);
	}
	return cameFrom;
};

// The way from a script to what it would have loaded with it, if it would: a
// file of this repo (from src/), or a package.
export const wayTo = (from: string, to: string) => {
	const src = resolve(import.meta.dirname, "../../src");
	const cameFrom = loadedFrom(resolve(src, from));
	let at: string | undefined = /\.tsx?$/.test(to) ? resolve(src, to) : to;
	if (!cameFrom.has(at)) {
		return undefined;
	}
	const way: string[] = [];
	for (; at; at = cameFrom.get(at)) {
		way.unshift(at.replace(`${src}/`, ""));
	}
	return way.join(" -> ");
};
