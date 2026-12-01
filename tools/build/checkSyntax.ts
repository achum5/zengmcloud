import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import path from "node:path";
import { FOLDER } from "../lib/rolldownConfig.ts";

// Every bundled file parsed as the browser will (an ES module), so a build
// that would throw on load - say "Identifier 'X' has already been declared",
// which the bundler lets through - fails here and is never deployed.
const checkFile = (filePath: string, source: string) =>
	new Promise<string | undefined>((resolve) => {
		const child = execFile(
			process.execPath,
			["--input-type=module", "--check"],
			{ maxBuffer: 64 * 1024 * 1024 },
			(error, _stdout, stderr) => {
				if (!error) {
					resolve(undefined);
					return;
				}
				const line =
					stderr.match(/^SyntaxError.*$/m)?.[0] ?? stderr.slice(-500);
				resolve(`${filePath}: ${line}`);
			},
		);
		child.stdin!.end(source);
	});

export const checkSyntax = async () => {
	const dir = path.join("build", FOLDER);
	const filePaths = (await fs.readdir(dir))
		.filter((filename) => filename.endsWith(".js"))
		.map((filename) => path.join(dir, filename));

	const errors: string[] = [];
	const CONCURRENCY = 8;
	for (let i = 0; i < filePaths.length; i += CONCURRENCY) {
		const batch = filePaths.slice(i, i + CONCURRENCY);
		const results = await Promise.all(
			batch.map(async (filePath) =>
				checkFile(filePath, await fs.readFile(filePath, "utf8")),
			),
		);
		for (const result of results) {
			if (result !== undefined) {
				errors.push(result);
			}
		}
	}

	if (errors.length > 0) {
		throw new Error(
			`Built JS that will not load in the browser:\n${errors.join("\n")}`,
		);
	}
};
