// THE 3D COURT'S STAGING, BUNDLED FOR THE SERVER (src/court/server.ts, run
// by functions/court.js) - and the name of the engine it is: the first 16
// hex of the SHA-256 of that bundle and the learned engine's weights. The
// site's build names its own engine so (see buildJs.ts), so a page asks for
// tapes staged by the very code it would stage with (see court3d/tapes.ts),
// and carries the two at /court/<engine>.mjs and /court/<engine>.bin, where
// the server fetches them the first time that engine is asked for. Anything
// else in a commit leaves the name - and every tape staged - as it was; a
// change to how a game is staged, a new name, everything staged again.
//
//   node tools/build/courtEngine.ts [dir]   - writes the two to dir
//                                             (build/court), for the emulator
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { rolldown } from "rolldown";
import { getRolldownTarget } from "../lib/browserslist.ts";
import { jsonUrlsDefine } from "../lib/jsonUrls.ts";
import { sportFunctions } from "../lib/rolldownPlugins/sportFunctions.ts";

const ROOT = path.join(import.meta.dirname, "..", "..");
const ENTRY = path.join(ROOT, "src", "court", "server.ts");
const WEIGHTS = path.join(ROOT, "public", "img", "possessions", "engine.bin");
const COURT_OUT = path.join(ROOT, "build", "court");

export const courtEngine = async (): Promise<{
	code: string;
	engine: string;
	weights: Buffer;
}> => {
	const bundle = await rolldown({
		input: ENTRY,
		cwd: ROOT,
		platform: "node",
		plugins: [sportFunctions("production", "basketball")],
		transform: {
			define: {
				__NODE_ENV: JSON.stringify("production"),
				__SPORT: JSON.stringify("basketball"),
				...jsonUrlsDefine(undefined),
			},
			target: getRolldownTarget(),
		},
		checks: { moduleLevelDirective: false, pluginTimings: false },
	});
	const { output } = await bundle.generate({
		format: "es",
		codeSplitting: false,
		// (Nothing of where it was built in it - the same name built anywhere.)
		comments: false,
		minify: false,
	});
	await bundle.close();
	const code = output[0].code;
	const weights = readFileSync(WEIGHTS);
	const engine = createHash("sha256")
		.update(code)
		.update(weights)
		.digest("hex")
		.slice(0, 16);
	return { code, engine, weights };
};

// The engine, where the server fetches it from (`dir`: the site's court/).
// (Not .js: not in what the service worker keeps on every device - see
// buildSw.ts.)
export const writeCourtEngine = async (dir = COURT_OUT) => {
	const { code, engine, weights } = await courtEngine();
	mkdirSync(dir, { recursive: true });
	writeFileSync(path.join(dir, `${engine}.mjs`), code);
	writeFileSync(path.join(dir, `${engine}.bin`), weights);
	return engine;
};

if (import.meta.main) {
	const engine = await writeCourtEngine(process.argv[2]);
	console.log(`court engine ${engine}`);
}
