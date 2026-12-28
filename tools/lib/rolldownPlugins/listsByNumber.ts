import type { RolldownPlugin } from "rolldown";
import { parseAst } from "rolldown/parseAst";

type Node = {
	type: string;
	start: number;
	end: number;
	[key: string]: unknown;
};

const isNode = (value: unknown): value is Node =>
	typeof (value as Node | null)?.type === "string";

const childrenOf = (node: Node) =>
	Object.values(node)
		.flatMap((value) => value)
		.filter(isNode);

const OWN_SCOPE = /Function/;

// Text in place of some, or put in at a point: after what is there already
// ("left") or before it ("right").
type Edit =
	| { start: number; end: number; text: string }
	| { at: number; side: "left" | "right"; text: string };

// What is taken out of a list by its place: [a, , b]. (A name for each, or a
// gap: with a default, a rest or a pattern of its own in it, left as it is.)
const namesOf = (pattern: Node): (string | undefined)[] | undefined => {
	if (pattern.type !== "ArrayPattern") {
		return;
	}
	const elements = pattern.elements as (Node | null)[];
	if (
		elements.length === 0 ||
		elements.some((x) => x !== null && x.type !== "Identifier")
	) {
		return;
	}
	return elements.map((x) => x?.name as string | undefined);
};
const taken = (names: (string | undefined)[], from: string) =>
	names.flatMap((name, i) =>
		name === undefined ? [] : [`${name} = ${from}[${i}]`],
	);

// A generator with something to do as it is left (a `finally`, a `using`):
// `for...of` tells it so when its loop ends early, by number nothing does.
const cleansUp = (node: Node): boolean =>
	childrenOf(node).some(
		(child) =>
			!OWN_SCOPE.test(child.type) &&
			((child.type === "TryStatement" && isNode(child.finalizer)) ||
				(child.type === "VariableDeclaration" &&
					/using/.test(child.kind as string)) ||
				cleansUp(child)),
	);

// How any list is gone through: an array as it is, anything else (a Map, a
// generator) asked for its next as the loop comes to it, no sooner.
const HELP = `
function $each(list) {
	if (Array.isArray(list) || ArrayBuffer.isView(list)) return list;
	const items = list[Symbol.iterator]();
	let n = 0;
	return {
		get length() {
			const next = items.next();
			if (next.done) return 0;
			if (n > 0) this[n - 1] = undefined;
			this[n] = next.value;
			n += 1;
			return n;
		},
	};
}
function $first(list, count) {
	if (Array.isArray(list) || ArrayBuffer.isView(list)) return list;
	const items = list[Symbol.iterator]();
	const first = [];
	while (first.length < count) {
		const next = items.next();
		if (next.done) return first;
		first.push(next.value);
	}
	items.return?.();
	return first;
}
`;

const editsOf = (code: string): Edit[] => {
	const edits: Edit[] = [];
	let count = 0;
	const name = (kind: string) => {
		count += 1;
		return `$${kind}${count}`;
	};
	const put = (start: number, end: number, text: string) => {
		edits.push({ start, end, text });
	};
	const add = (at: number, side: "left" | "right", text: string) => {
		edits.push({ at, side, text });
	};

	// for (const x of xs) ...
	const loop = (node: Node) => {
		const left = node.left as Node;
		const right = node.right as Node;
		const body = node.body as Node;
		const kind = left.kind as string;
		if (
			node.await ||
			left.type !== "VariableDeclaration" ||
			(kind !== "const" && kind !== "let")
		) {
			return;
		}
		const { id } = (left.declarations as { id: Node }[])[0]!;
		const list = name("list");
		const i = name("i");
		const names = namesOf(id);
		let own = `${kind} ${code.slice(id.start, id.end)} = ${list}[${i}];`;
		if (names) {
			const item = name("item");
			own = [
				`const ${item} = $first(${list}[${i}], ${names.length});`,
				...taken(names, item).map((x) => `${kind} ${x};`),
			].join(" ");
		}
		put(node.start, right.start, `for (let ${list} = $each(`);
		put(
			right.end,
			body.start,
			`), ${i} = 0; ${i} < ${list}.length; ${i}++) { ${own} `,
		);
		add(body.end, "left", " }");
	};

	// const [a, b] = pair
	const declared = (node: Node) => {
		const id = node.id as Node;
		const init = node.init;
		const names = namesOf(id);
		if (!isNode(init) || !names) {
			return;
		}
		const item = name("item");
		put(id.start, init.start, ` ${item} = $first(`);
		add(
			init.end,
			"left",
			`, ${[`${names.length})`, ...taken(names, item)].join(", ")}`,
		);
	};

	// ([a, b]) => ...
	const handed = (node: Node) => {
		const patterns = (node.params as Node[]).map((param) => ({
			param,
			names: namesOf(param),
		}));
		if (
			node.generator ||
			node.async ||
			!patterns.some(({ names }) => names) ||
			// (A default or a pattern beside it might be worked out from it.)
			patterns.some(({ param, names }) => !names && param.type !== "Identifier")
		) {
			return;
		}
		const own: string[] = [];
		for (const { param, names } of patterns) {
			if (names) {
				const arg = name("arg");
				const item = name("item");
				put(param.start, param.end, arg);
				own.push(
					`${item} = $first(${arg}, ${names.length})`,
					...taken(names, item),
				);
			}
		}
		const text = `let ${own.join(", ")};`;
		const body = node.body as Node;
		if (body.type === "BlockStatement") {
			add(body.start + 1, "right", ` ${text}`);
			return;
		}
		// (Between the arrow and the function's end, any brackets round what it
		// gives back and all.)
		add(code.lastIndexOf("=>", body.start) + 2, "right", ` { ${text} return (`);
		add(node.end, "left", "); }");
	};

	// (What is inside first: where the two end at one place, its text goes
	// before.)
	const look = (node: Node) => {
		for (const child of childrenOf(node)) {
			look(child);
		}
		if (OWN_SCOPE.test(node.type)) {
			if (node.generator && cleansUp(node.body as Node)) {
				throw new Error(
					`listsByNumber.ts: a loop left early wouldn't tell this generator, and it has a finally:\n${code.slice(node.start, node.start + 300)}`,
				);
			}
			handed(node);
		} else if (node.type === "ForOfStatement") {
			loop(node);
		} else if (node.type === "VariableDeclarator") {
			declared(node);
		}
	};
	look(parseAst(code) as unknown as Node);
	return edits;
};

type Editable = {
	update: (start: number, end: number, text: string) => unknown;
	appendLeft: (at: number, text: string) => unknown;
	prependRight: (at: number, text: string) => unknown;
	append: (text: string) => unknown;
};
export const byNumber = (code: string, s: Editable): boolean => {
	const edits = editsOf(code);
	for (const edit of edits) {
		if (!("at" in edit)) {
			s.update(edit.start, edit.end, edit.text);
		} else if (edit.side === "left") {
			s.appendLeft(edit.at, edit.text);
		} else {
			s.prependRight(edit.at, edit.text);
		}
	}
	if (edits.length > 0) {
		s.append(HELP);
	}
	return edits.length > 0;
};

// LISTS GONE THROUGH BY NUMBER. Safari compiles `for (const x of xs)` to
// about 3.4 KB of machine code where the same loop by number takes 1.1, and
// `const [a, b] = pair` to 3.8 where pair[0] and pair[1] take 0.5: both ask
// the list how it wants to be gone through, step by step, each time they are
// written. Compiled code, and what Safari keeps beside it, is a third of what
// a 3D game holds on a phone (2026-12-28). So a build has both written the
// short way, and they mean the same.
export const listsByNumber = () =>
	({
		name: "lists-by-number",
		renderChunk(code, _chunk, _options, meta) {
			const s = meta.magicString!;
			if (byNumber(code, s)) {
				return { code: s };
			}
		},
	}) satisfies RolldownPlugin;
