// Before a push to master: does it take anybody else's work back out?
//
//   node tools/nothingUndone.ts             what HEAD would push
//   node tools/nothingUndone.ts <from> <to> any two commits
//
// Many threads push to master. A push made from old files - a branch squashed
// onto the newest master, a file copied over from before - puts every file
// it holds back the way it was, and git says nothing: 0157a2d (2026-12-23)
// took the title celebration and Orlando's arena out like that. So: each
// change (hunk) of the last two days' commits that is in master now, and
// that the push would put back, line for line, to how it was before that
// commit. Changing what somebody wrote is no such thing; only going back is.
//
// Not told: a thread's own commits (the same Claude-Session), and a commit the
// push says it takes back on purpose - git revert's own "This reverts commit
// <sha>", or a line "Undoes: <sha>".
//
// .husky/pre-push runs it by itself where the hooks are installed.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const DAYS = 2;
// So many of a commit's changes put back is no accident of tuning; or fewer,
// where they are half of all it did.
const MANY = 3;
const HALF = 0.5;

const git = (...args: string[]) =>
	execFileSync("git", args, {
		encoding: "utf8",
		maxBuffer: 1 << 30,
		stdio: ["ignore", "pipe", "ignore"],
	});

const lines = (text: string) => text.split("\n").filter((line) => line !== "");

type Blobs = { from: string; to: string };

// (":100644 100644 <was> <is> M<tab>file", the lines git calls raw.)
const rawFiles = (text: string) => {
	const files = new Map<string, Blobs>();
	for (const match of text.matchAll(
		/^:\d+ \d+ ([\da-f]+) ([\da-f]+) \w+\t(.+)$/gm,
	)) {
		files.set(match[3]!, { from: match[1]!, to: match[2]! });
	}
	return files;
};

const NONE = /^0+$/;

const contents = new Map<string, string>();
const read = (blob: string) => {
	let text = contents.get(blob);
	if (text === undefined) {
		text = NONE.test(blob) ? "" : `\n${git("cat-file", "blob", blob)}\n`;
		contents.set(blob, text);
	}
	return text;
};

// A commit's changes, file by file: the lines there before each and after it,
// the three round it with them.
type Hunk = { before: string; after: string };
const hunksIn = (patch: string) => {
	const files = new Map<string, Hunk[]>();
	for (const diff of patch.split(/^diff --git /m).slice(1)) {
		const file = /^(?:\+{3} b|-{3} a)\/(.+?)\t?$/m.exec(diff)?.[1];
		if (file === undefined) {
			continue;
		}
		const hunks: Hunk[] = [];
		for (const part of diff.split(/^@@ .*$/m).slice(1)) {
			const before: string[] = [];
			const after: string[] = [];
			for (const line of part.split("\n").slice(1)) {
				const text = line.slice(1);
				if (line.startsWith("+")) {
					after.push(text);
				} else if (line.startsWith("-")) {
					before.push(text);
				} else if (line.startsWith(" ")) {
					before.push(text);
					after.push(text);
				}
			}
			hunks.push({
				before: `\n${before.join("\n")}\n`,
				after: `\n${after.join("\n")}\n`,
			});
		}
		files.set(file, hunks);
	}
	return files;
};

const sessionsIn = (message: string) =>
	[...message.matchAll(/^Claude-Session: *(\S+)/gm)].map((match) => match[1]!);

export const undoneBy = (from: string, to: string) => {
	const pushed = rawFiles(
		git("diff-tree", "-r", "--no-renames", "--no-abbrev", from, to),
	);
	if (pushed.size === 0) {
		return [];
	}
	const said = git("log", "--format=%B", `${from}..${to}`);
	const own = new Set(sessionsIn(said));
	const meant = [
		...said.matchAll(/(?:This reverts commit|^Undoes:) *([\da-f]{7,40})/gm),
	].map((match) => match[1]!);

	// All of the last days' commits, and (of what is pushed) their changes.
	const since = `--since=${Number(git("log", "-1", "--format=%ct", from)) - DAYS * 86400}`;
	const log = (format: string, ...args: string[]) =>
		git(
			"log",
			"--no-merges",
			"--no-renames",
			since,
			`--format=${format}`,
			...args,
		)
			.split("\u0001")
			.slice(1);
	const patches = new Map<string, string>();
	for (const entry of log("%x01%H", "-p", from, "--", ...pushed.keys())) {
		patches.set(entry.slice(0, 40), entry);
	}

	const found: { commit: string; put: number; of: number; files: string[] }[] =
		[];
	for (const entry of log("%x01%H%n%B%x02", "--raw", "--no-abbrev", from)) {
		const commit = entry.slice(0, 40);
		const [message, raw] = entry.split("\u0002");
		if (
			!patches.has(commit) ||
			meant.some((sha) => commit.startsWith(sha)) ||
			sessionsIn(message!).some((session) => own.has(session))
		) {
			continue;
		}

		const hunks = hunksIn(patches.get(commit)!);
		let put = 0;
		let of = 0;
		const files: string[] = [];
		for (const [file, blobs] of rawFiles(raw!)) {
			const push = pushed.get(file);
			const its = hunks.get(file) ?? [];
			const all = Math.max(1, its.length);
			let here = 0;
			if (push?.to === blobs.from) {
				// All of the file as it was, or gone again.
				here = all;
			} else if (push && !NONE.test(push.from) && !NONE.test(push.to)) {
				const now = read(push.from);
				const then = read(push.to);
				here = its.filter(
					({ before, after }) =>
						then.includes(before) &&
						now.includes(after) &&
						!now.includes(before) &&
						!then.includes(after),
				).length;
			}
			of += all;
			if (here > 0) {
				put += here;
				files.push(file);
			}
		}
		if (put >= MANY || (put > 0 && put >= of * HALF)) {
			found.push({ commit, put, of, files });
		}
	}
	return found;
};

const pushes = (): [string, string][] => {
	const [from, to] = process.argv.slice(2);
	if (from === "--hook") {
		// Git's own list of what is being pushed.
		return lines(readFileSync(0, "utf8"))
			.map((line) => line.split(" "))
			.filter(
				([, local, ref, remote]) =>
					ref === "refs/heads/master" &&
					!NONE.test(local!) &&
					!NONE.test(remote!),
			)
			.map(([, local, , remote]) => [remote!, local!]);
	}
	return [[from ?? "origin/master", to ?? "HEAD"]];
};

if (import.meta.main) {
	let bad = false;
	for (const [from, to] of pushes()) {
		for (const { commit, put, of, files } of undoneBy(from, to)) {
			bad = true;
			console.error(
				`This push takes back ${git("log", "-1", "--format=%h %s", commit).trim()}\n  ${put} of its ${of} changes, in ${files.slice(0, 5).join(", ")}${files.length > 5 ? `, and ${files.length - 5} more files` : ""}`,
			);
		}
	}
	if (bad) {
		console.error(
			'\nNot pushed. Put it back: `git merge origin/master`, keeping both sides, never files from before it. Meant: a line "Undoes: <sha>" in a commit message.',
		);
		process.exit(1);
	}
}
