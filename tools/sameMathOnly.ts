// Is a 3D game staged in the shared math alone? Every device stages the game
// for itself, and all have to come out with the very same one - but some of
// Math is each browser's own, in the last bit or two, and one bit tips one
// choice (see court3d/sameMath.ts).
//
//   node tools/sameMathOnly.ts
//
// Read out of the code itself, a second or two, so that no push need go
// without it: .husky/pre-push runs it by itself where the hooks are installed.
// Told, in every file staging brings in:
// - a power that is no square (or two to a whole number) - ** is the
//   browser's own, and so is Math.pow, which the build writes as **. Ask
//   sameMath.ts's pow for it.
// - whatever of Math sameMath.ts has no sums of its own for (log1p, cbrt...);
// - Math's sines, logs and so on where a file is first read, outside of
//   sameEverywhere: nobody is staging yet, so those are the browser's own,
//   kept for good;
// - the device's clock and its dice.

import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import ts from "typescript";

const COURT = path.join(
	import.meta.dirname,
	"../src/ui/views/LiveGame/court3d",
);

// What staging runs: the court worker's (src/court) - each part, then each
// man's strides through it - and the page's putting the parts together.
const STAGING = [
	"director.ts",
	"shotSpots.ts",
	"learned/load.ts",
	"learned/engine.ts",
	"parts.ts",
	"starts.ts",
];
// (Not staging, though staging's files bring it in: the word a staging worker
// sends that it is still at it, which changes nothing staged.)
const NOT_STAGING = [/\/stagingTick\.ts$/];
// Allowed, and why: the clock that says how much of the ball's facing is
// worked out ahead in a frame (evaluate.ts's warmFaces), never what it is;
// how long ago numbers put by were last read (shelf.ts), never what they are,
// and nothing is put by while a game is staged;
// the dice a game's seeded ones stand in for (courtRng.ts), never thrown
// while a game is staged (sameGame.test.ts); and sameMath.ts itself.
const ALLOWED: [RegExp, RegExp][] = [
	[/\/evaluate\.ts$/, /^performance\.now$/],
	[/\/shelf\.ts$/, /^performance\.now$/],
	[/\/courtRng\.ts$/, /^Math\.random$/],
	[/\/sameMath\.ts$/, /^Math\.pow$/],
];
// The same in every browser as it is: exact, by what JavaScript is.
const EXACT = new Set(
	"abs ceil clz32 floor fround imul max min round sign sqrt trunc PI E LN2 LN10 LOG2E LOG10E SQRT2 SQRT1_2".split(
		" ",
	),
);

// (Math's own that sameEverywhere stands in for: read off sameMath.ts.)
const standIns = (): Set<string> => {
	const src = readFileSync(path.join(COURT, "sameMath.ts"), "utf8");
	const table = src.match(/\bSAME = {([^}]*)}/)?.[1] ?? "";
	return new Set([...table.matchAll(/^\s*(\w+): same/gm)].map((m) => m[1]!));
};

const parse = (file: string, src = readFileSync(file, "utf8")) =>
	ts.createSourceFile(file, src, ts.ScriptTarget.Latest, true);

// (The files it reads in, types left out.)
const reads = (source: ts.SourceFile): string[] => {
	const out: string[] = [];
	const add = (at: ts.Node | undefined) => {
		if (at && ts.isStringLiteralLike(at) && /^\..*\.tsx?$/.test(at.text)) {
			out.push(path.join(path.dirname(source.fileName), at.text));
		}
	};
	const walk = (node: ts.Node) => {
		if (ts.isImportDeclaration(node)) {
			const named = node.importClause?.namedBindings;
			const types =
				node.importClause?.isTypeOnly ||
				(named !== undefined &&
					node.importClause!.name === undefined &&
					ts.isNamedImports(named) &&
					named.elements.length > 0 &&
					named.elements.every((e) => e.isTypeOnly));
			if (!types) {
				add(node.moduleSpecifier);
			}
		} else if (ts.isExportDeclaration(node) && !node.isTypeOnly) {
			add(node.moduleSpecifier);
		} else if (
			ts.isCallExpression(node) &&
			node.expression.kind === ts.SyntaxKind.ImportKeyword
		) {
			add(node.arguments[0]);
		}
		ts.forEachChild(node, walk);
	};
	walk(source);
	return out;
};

const whole = (node: ts.Node): boolean => {
	const n = ts.isParenthesizedExpression(node) ? node.expression : node;
	return ts.isPrefixUnaryExpression(n)
		? whole(n.operand)
		: ts.isNumericLiteral(n)
			? Number.isInteger(Number(n.text))
			: // (Counted, not measured: its name is all there is to go by.)
				ts.isIdentifier(n) || ts.isBinaryExpression(n);
};
const isNumber = (node: ts.Node, is: number) =>
	ts.isNumericLiteral(node) && Number(node.text) === is;

export const notShared = (
	file: string,
	src?: string,
	shared = standIns(),
	source = parse(file, src),
): string[] => {
	const found: string[] = [];
	const tell = (node: ts.Node, what: string) => {
		const { line } = source.getLineAndCharacterOfPosition(node.getStart());
		found.push(
			`${path.relative(COURT, file)}:${line + 1}: ${what}: ${source.text.split("\n")[line]!.trim().slice(0, 100)}`,
		);
	};
	// `later`: run when called, not as the file is first read.
	const walk = (node: ts.Node, later: boolean) => {
		if (
			ts.isBinaryExpression(node) &&
			(node.operatorToken.kind === ts.SyntaxKind.AsteriskAsteriskToken ||
				node.operatorToken.kind === ts.SyntaxKind.AsteriskAsteriskEqualsToken)
		) {
			if (
				!isNumber(node.right, 2) &&
				!(isNumber(node.left, 2) && whole(node.right))
			) {
				tell(node.operatorToken, "a power, the browser's own");
			}
		}
		if (
			ts.isPropertyAccessExpression(node) &&
			ts.isIdentifier(node.expression)
		) {
			const name = `${node.expression.text}.${node.name.text}`;
			const allowed = ALLOWED.some(([f, l]) => f.test(file) && l.test(name));
			if (!allowed) {
				if (name === "Date.now" || name === "performance.now") {
					tell(node, "the device's clock");
				} else if (name.startsWith("Math.") && !EXACT.has(node.name.text)) {
					if (!shared.has(node.name.text)) {
						tell(node, `${name}, the browser's own`);
					} else if (!later) {
						tell(node, `${name} before anybody stages, the browser's own`);
					}
				}
			}
		}
		if (
			ts.isNewExpression(node) &&
			ts.isIdentifier(node.expression) &&
			node.expression.text === "Date"
		) {
			tell(node, "the device's clock");
		}
		const within = later || ts.isFunctionLike(node);
		ts.forEachChild(node, (child) => {
			walk(child, within);
		});
	};
	walk(source, false);
	return found;
};

export const checkStaging = (): { files: number; found: string[] } => {
	const shared = standIns();
	const seen = new Set<string>();
	const found: string[] = [];
	const todo = STAGING.map((f) => path.join(COURT, f));
	while (todo.length > 0) {
		const file = todo.pop()!;
		if (
			seen.has(file) ||
			NOT_STAGING.some((r) => r.test(file)) ||
			!existsSync(file)
		) {
			continue;
		}
		seen.add(file);
		// (Numbers written out by the bakes: long, and nothing worked out.)
		if (file.endsWith(".data.ts")) {
			continue;
		}
		const source = parse(file);
		todo.push(...reads(source));
		found.push(...notShared(file, undefined, shared, source));
	}
	return { files: seen.size, found };
};

if (import.meta.main) {
	const { files, found } = checkStaging();
	if (files < 30 || standIns().size < 10) {
		console.error(`sameMathOnly: only ${files} files looked at - see STAGING`);
		process.exit(1);
	}
	if (found.length > 0) {
		console.error(
			`3D games are staged with math that differs from browser to browser: league mates would see different games.\n\n${found.join("\n")}\n\nPowers: sameMath.ts's pow. The rest: one of its sums, inside sameEverywhere (tools/sameMathOnly.ts says more).`,
		);
		process.exit(1);
	}
	console.log(`sameMathOnly: ${files} files, all in the shared math`);
}
