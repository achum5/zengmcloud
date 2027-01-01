// Puts one of this folder's programs in a single file node runs as it is, the
// game's own code in it built as the site builds it (basketball).
import { rolldown } from "rolldown";
import { getRolldownTarget } from "../lib/browserslist.ts";
import { jsonUrlsDefine } from "../lib/jsonUrls.ts";
import { sportFunctions } from "../lib/rolldownPlugins/sportFunctions.ts";

export const bundle = async (input: string, file: string) => {
	const built = await rolldown({
		input,
		platform: "node",
		external: ["vitest"],
		plugins: [sportFunctions("production", "basketball")],
		transform: {
			define: {
				__NODE_ENV: '"production"',
				__SPORT: '"basketball"',
				...jsonUrlsDefine(undefined as any),
			},
			target: getRolldownTarget(),
		},
		checks: { moduleLevelDirective: false, pluginTimings: false } as any,
	});
	await built.write({
		file,
		format: "es",
		codeSplitting: false,
		minify: false,
	} as any);
	await built.close();
};
