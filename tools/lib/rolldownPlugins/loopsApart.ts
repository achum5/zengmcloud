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

const LOOP = /^(?:For|While|DoWhile|ForIn|ForOf)Statement$/;
const OWN_SCOPE = /Function/;

type Edit = { start: number; end: number; text: string };
type Loop = {
	start: number;
	end: number;
	// Its `var`s, seen by the rest of the file: declared beside the function,
	// only given their values in it.
	names: string[];
	edits: Edit[];
};

// The loop as one in a function of its own - undefined if it can't be: an
// `await` in it, or a jump to a label outside of it.
const apart = (loop: Node): Loop | undefined => {
	const labels = new Set<string>();
	const jumps = new Set<string>();
	const names = new Set<string>();
	const edits: Edit[] = [];
	const fine = (node: Node): boolean => {
		if (OWN_SCOPE.test(node.type)) {
			return true;
		}
		if (
			node.type === "AwaitExpression" ||
			(node.type === "ForOfStatement" && node.await)
		) {
			return false;
		}
		if (node.type === "VariableDeclaration") {
			if (node.kind === "await using") {
				return false;
			}
			if (node.kind === "var") {
				const declared = node.declarations as (Node & {
					id: Node & { name: string };
					init: Node | null;
				})[];
				edits.push({ start: node.start, end: declared[0]!.start, text: "" });
				for (const { id, init } of declared) {
					if (id.type !== "Identifier") {
						return false;
					}
					names.add(id.name);
					if (!init && !node.each) {
						edits.push({ start: id.start, end: id.end, text: "void 0" });
					}
				}
			}
		}
		if (/^For(?:In|Of)Statement$/.test(node.type)) {
			(node.left as Node).each = true;
		}
		const label = (node.label as { name: string } | null | undefined)?.name;
		if (label !== undefined) {
			(node.type === "LabeledStatement" ? labels : jumps).add(label);
		}
		return childrenOf(node).every(fine);
	};
	return fine(loop) && [...jumps].every((label) => labels.has(label))
		? { start: loop.start, end: loop.end, names: [...names], edits }
		: undefined;
};

// Loops a script runs as it loads, outside of any function.
export const topLevelLoops = (code: string) => {
	const loops: Loop[] = [];
	const look = (node: Node) => {
		if (OWN_SCOPE.test(node.type)) {
			return;
		}
		const inner =
			node.type === "LabeledStatement" && isNode(node.body) ? node.body : node;
		const loop = LOOP.test(inner.type) ? apart(node) : undefined;
		if (loop) {
			loops.push(loop);
			return;
		}
		for (const child of childrenOf(node)) {
			look(child);
		}
	};
	look(parseAst(code) as unknown as Node);
	return loops;
};

// Each of those put in a function of its own. Safari compiles code once a
// loop in it has gone round a few hundred times - all of the function the
// loop is in, and for a loop outside of any that is all of the script's own
// top level: 9 MB of machine code each for the page and the league's worker
// and 5 MB for every 3D game builder, for tables filled once.
export const loopsApart = () =>
	({
		name: "loops-apart",
		renderChunk(code, _chunk, _options, meta) {
			const loops = topLevelLoops(code);
			if (loops.length === 0) {
				return;
			}
			const s = meta.magicString!;
			for (const { start, end, names, edits } of loops) {
				for (const edit of edits) {
					s.update(edit.start, edit.end, edit.text);
				}
				const vars = names.length > 0 ? `var ${names.join(", ")}; ` : "";
				s.appendRight(start, `{${vars}(() => {`);
				s.appendLeft(end, "})();}");
			}
			return { code: s };
		},
	}) satisfies RolldownPlugin;
