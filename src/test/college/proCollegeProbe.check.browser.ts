import { test } from "vitest";
import { cdp, commands } from "vitest/browser";
import "../../worker/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { league } from "../../worker/core/index.ts";
import {
	getSpeedLog,
	setSpeedLog,
} from "../../worker/core/collegeLevel/speedLog.ts";
import { setCollegeSimStarter } from "../../worker/core/collegeLevel/helper.ts";
import { conditions, createLeague, runSeasons } from "./proCollegeRun.ts";

// The pro + college probe in a real browser (real IndexedDB, the browser's
// own storage estimate), with the College Test page's speed log on. Run:
//   BROWSER_CHECKS=1 npx vitest --run --project browser-basketball \
//     src/test/college/proCollegeProbe.check.browser.ts
// Settings from src/test/college/out/probe.json ({ seasons, college, name,
// throttle, helper }),
// output to src/test/college/out/ (not committed).

const OUT_DIR = "src/test/college/out";

const readConfig = async () => {
	try {
		return JSON.parse(await commands.readFile(`${OUT_DIR}/probe.json`)) as {
			seasons?: number;
			college?: boolean;
			name?: string;
			// CPU slowed this many times (Chrome's own throttling), for a rough
			// phone.
			throttle?: number;
			// College games on a second worker (collegeLevel/helper.ts).
			helper?: boolean;
		};
	} catch {
		return {};
	}
};

test(
	"pro + college probe in the browser",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const config = await readConfig();
		const seasons = config.seasons ?? 2;
		const college = config.college ?? true;
		const name = config.name ?? (college ? "browser" : "browser_off");
		const out = `${OUT_DIR}/${name}.jsonl`;
		let text = "";
		const write = async (line: object) => {
			text += JSON.stringify(line) + "\n";
			await commands.writeFile(out, text);
		};

		if (config.throttle) {
			await (cdp() as any).send("Emulation.setCPUThrottlingRate", {
				rate: config.throttle,
			});
		}
		if (config.helper) {
			conditions.hostID = 0;
			setCollegeSimStarter(async (port) => {
				const worker = new Worker(
					new URL("../../collegeSim/index.ts", import.meta.url),
					{ type: "module" },
				);
				worker.postMessage({ port }, [port]);
			});
		}
		const t0 = performance.now();
		await createLeague(9900, college);
		await setSpeedLog(true, true);
		await write({
			created: true,
			secs: Math.round((performance.now() - t0) / 100) / 10,
			college,
			cores: navigator.hardwareConcurrency,
			throttle: config.throttle,
			helper: !!config.helper,
		});
		try {
			await runSeasons({
				seasons,
				college,
				write,
				heapMB: () => {
					const memory = (performance as any).memory;
					return memory ? Math.round(memory.usedJSHeapSize / 1e6) : undefined;
				},
				sizes: async () => {
					const estimate = await navigator.storage.estimate();
					const out: Record<string, unknown> = {
						usageMB: Math.round((estimate.usage ?? 0) / 1e5) / 10,
					};
					for (const store of Array.from(
						(idb.league as any).objectStoreNames as string[],
					)) {
						out[store] = await (idb.league as any).count(store);
					}
					return out;
				},
			});
		} finally {
			const log = await getSpeedLog();
			await commands.writeFile(`${OUT_DIR}/${name}.log`, log.lines.join("\n"));
			await setSpeedLog(false, true);
			setCollegeSimStarter(undefined);
			delete conditions.hostID;
			await league.remove(g.get("lid"));
		}
	},
);
