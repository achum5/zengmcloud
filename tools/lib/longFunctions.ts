import { readFileSync } from "node:fs";
import ts from "typescript";

// HOW LONG EACH FUNCTION OF A FILE IS, without those inside it: how many parts
// (words, sums, calls) it is read as, which is what the script engine goes by. A
// function is made ready to run whole, again and again through a game, and what
// that takes grows faster than its length: the longest of the 3D's took 20 s of
// every 90 of a phone's and tens of MB (WebKit, 2027-01-01).
const functionParts = (node: ts.Node): number => {
	let parts = 1;
	ts.forEachChild(node, (child) => {
		if (ts.isTypeNode(child) || ts.isTypeParameterDeclaration(child)) {
			return;
		}
		parts += ts.isFunctionLike(child) ? 1 : functionParts(child);
	});
	return parts;
};

export const longFunctions = (file: string, most: number) => {
	const source = ts.createSourceFile(
		file,
		readFileSync(file, "utf8"),
		ts.ScriptTarget.Latest,
		true,
	);
	const long: { name: string; line: number; parts: number }[] = [];
	const look = (node: ts.Node) => {
		if (ts.isFunctionLike(node)) {
			const parts = functionParts(node);
			if (parts > most) {
				// (Or what it is handed to makes: made(() => ...).)
				const of = ts.isCallExpression(node.parent)
					? node.parent.parent
					: node.parent;
				const name =
					node.name ??
					(ts.isVariableDeclaration(of) || ts.isPropertyAssignment(of)
						? of.name
						: undefined);
				long.push({
					name: name?.getText() ?? "one without a name",
					line: source.getLineAndCharacterOfPosition(node.getStart()).line + 1,
					parts,
				});
			}
		}
		ts.forEachChild(node, look);
	};
	look(source);
	return long;
};
