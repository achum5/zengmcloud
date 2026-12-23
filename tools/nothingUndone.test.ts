import { execFileSync, spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterAll, assert, beforeAll, test } from "vitest";

const SCRIPT = path.join(import.meta.dirname, "nothingUndone.ts");
let dir: string;

const git = (...args: string[]) =>
	execFileSync(
		"git",
		["-c", "user.name=a", "-c", "user.email=a@b.c", ...args],
		{ cwd: dir, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] },
	).trim();
const write = (file: string, lines: string[]) => {
	writeFileSync(path.join(dir, file), `${lines.join("\n")}\n`);
};
const commit = (message: string, session: string) => {
	git("add", "-A");
	git("commit", "-qm", `${message}\n\nClaude-Session: ${session}`);
	return git("rev-parse", "HEAD");
};
const check = (from: string, to: string) =>
	spawnSync("node", [SCRIPT, from, to], { cwd: dir, encoding: "utf8" });

const START = Array.from({ length: 60 }, (_, i) => `line ${i}`);
// Somebody's push: three places in one file, and a file of its own.
const THEIRS = START.map((line, i) =>
	i % 20 === 10 ? `${line} better` : line,
);
let theirs: string;

beforeAll(() => {
	dir = mkdtempSync(path.join(tmpdir(), "undone-"));
	git("init", "-q");
	write("a.ts", START);
	commit("start", "one");
	write("a.ts", THEIRS);
	write("b.ts", ["new"]);
	theirs = commit("theirs", "one");
});
afterAll(() => {
	rmSync(dir, { recursive: true });
});

// The next push, on top of theirs.
const push = (
	lines: string[],
	b: boolean,
	message: string,
	session: string,
) => {
	git("checkout", "-q", "--detach", theirs);
	write("a.ts", lines);
	if (!b) {
		rmSync(path.join(dir, "b.ts"));
	}
	return commit(message, session);
};

test("a push from old files is told, with whose work it takes back", () => {
	const to = push([...START, "mine"], false, "mine", "two");
	const { status, stderr } = check(theirs, to);
	assert.strictEqual(status, 1);
	assert.include(stderr, "theirs");
	assert.include(stderr, "a.ts, b.ts");
});

test("work on top of theirs is not, nor theirs written anew", () => {
	assert.strictEqual(
		check(theirs, push([...THEIRS, "mine"], true, "mine", "two")).status,
		0,
	);
	const anew = THEIRS.map((line) => line.replace("better", "best"));
	assert.strictEqual(check(theirs, push(anew, true, "mine", "two")).status, 0);
});

test("nor what is taken back on purpose, or by who wrote it", () => {
	assert.strictEqual(
		check(
			theirs,
			push(START, false, `mine\n\nUndoes: ${theirs.slice(0, 9)}`, "two"),
		).status,
		0,
	);
	assert.strictEqual(
		check(theirs, push(START, false, "mine", "one")).status,
		0,
	);
});
