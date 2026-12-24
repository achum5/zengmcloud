import { spawn } from "node:child_process";
import path from "node:path";
import { mkdtemp, writeFile } from "node:fs/promises";
import os from "node:os";
import { assert, test } from "vitest";
import { bundleForServer } from "../tools/build/buildServer.ts";

// THE GUARD, on a server that hangs: a program of its own, brought down from
// its own second thread as Google would find it.

const STUCK_AFTER_MS = 1000;

const run = async (turn: string) => {
	const dir = await mkdtemp(path.join(os.tmpdir(), "guard-"));
	const guard = await bundleForServer(
		path.resolve("server/guard.ts"),
		"basketball",
	);
	const main = path.join(dir, "main.ts");
	await writeFile(
		main,
		`import { Watch } from ${JSON.stringify(path.resolve("server/watch.ts"))};
		const watch = new Watch(${JSON.stringify(guard)}, {
			google: { project: "p", bucket: "b", queue: { location: "l", name: "q" }, wakeUrl: "", account: "" },
			service: "s", rules: "", stuckAfterMs: ${STUCK_AFTER_MS},
		} as any);
		await watch.ready;
		const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
		watch.alive();
		${turn}
		watch.done();
		await pause(6000);
		console.log("still here");
		process.exit(0);`,
	);
	const file = path.join(dir, "main.mjs");
	await writeFile(file, await bundleForServer(main, "basketball"));
	const server = spawn(process.execPath, [file]);
	let said = "";
	for (const stream of [server.stdout, server.stderr]) {
		stream.on("data", (text) => {
			said += text;
		});
	}
	const signal = await new Promise((resolve) => {
		server.on("exit", (_code, signal) => {
			resolve(signal);
		});
	});
	return { signal, said };
};

test("a server that hangs is brought down, one that works or sleeps isn't", async () => {
	const [spinning, waiting, working] = await Promise.all([
		run("for (let i = 0; Date.now() > 0; i++) { watch.shutTill; }"),
		run("await pause(60_000);"),
		run("for (let i = 0; i < 14; i++) { await pause(500); watch.alive(); }"),
	]);
	for (const { signal, said } of [spinning, waiting]) {
		assert.equal(signal, "SIGKILL", said);
		assert.match(said, /It hung/);
	}
	assert.isNull(working.signal, working.said);
	assert.match(working.said, /still here/);
}, 60_000);
