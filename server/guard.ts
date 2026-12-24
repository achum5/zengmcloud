// WATCHES THE SERVER, in a thread of its own (watch.ts starts it), so that it
// goes on when the game's hangs: a turn that doesn't end has the whole server
// brought down (what it was at is tried again from the last save, host.ts), and
// one that costs too much is shut (keeper.ts).

import { writeSync } from "node:fs";
import { parentPort, workerData } from "node:worker_threads";
import { askForCall, call, Storage, type Google } from "./googleCalls.ts";
import { Keeper } from "./keeper.ts";
import { putRules } from "./putRules.ts";
import { readUsage } from "./usage.ts";

export type GuardData = {
	google: Google;
	service: string;
	rules: string;
	// Undefined: put on by a setup from before there was one.
	cost?: { limit: number; from: number };
	stuckAfterMs: number;
	// [0]: when the turn that is going on last got anywhere, 0 with none going
	// on. [1]: till when the server is shut, 0 when it isn't.
	shared: BigInt64Array;
};
// A look at the costs asked for: its number comes back once it's done, whether
// Google's counts could be had, and whether the next look has been asked for.
export type Looked = { asked: number; counted: boolean; comesBack: boolean };

const LOOK_EVERY_MS = 5 * 60_000;
const LOOK_AT_MOST_EVERY_MS = 60_000;
const WATCH_EVERY_MS = 5000;
// What is being played when it's shut has this long to end.
const LAST_TURN_MS = 60_000;
const CLOSED_RULES = `// Online leagues 0
rules_version = '2';
service cloud.firestore {
  match /databases/{database}/documents {
    match /{document=**} {
      allow read, write: if false;
    }
  }
}
`;

const { google, service, rules, cost, stuckAfterMs, shared } =
	workerData as GuardData;

// (Straight out: a thread's own console waits for the one that hangs.)
const log = (event: string, data: Record<string, unknown>) => {
	writeSync(1, `${JSON.stringify({ message: event, ...data })}\n`);
};
const pause = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});
const busySince = () => Number(Atomics.load(shared, 0));
const bringDown = (why: string) => {
	log("brought down", { why });
	process.kill(process.pid, "SIGKILL");
};

setInterval(() => {
	const since = busySince();
	if (since > 0 && Date.now() > since + stuckAfterMs) {
		bringDown("It hung.");
	}
}, WATCH_EVERY_MS);

const { project, queue, account } = google;
const serviceUrl = `/v2/projects/${project}/locations/${queue.location}/services/${service}`;
const run = async (path: string, body?: unknown) =>
	(
		await call("https://run.googleapis.com", false, `${serviceUrl}:${path}`, {
			body: body === undefined ? undefined : JSON.stringify(body),
		})
	).json() as Promise<any>;
const INVOKER = "roles/run.invoker";

const keeper =
	cost &&
	new Keeper(
		{
			files: new Storage(google),
			usage: (from, now) => readUsage(project, from, now),
			// (Shut, only the server's own timer gets in.)
			async openDoor(open) {
				const policy = await run("getIamPolicy");
				const members = [open ? "allUsers" : `serviceAccount:${account}`];
				const others = (policy.bindings ?? []).filter(
					({ role }: { role: string }) => role !== INVOKER,
				);
				await run("setIamPolicy", {
					policy: {
						...policy,
						bindings: [...others, { role: INVOKER, members }],
					},
				});
			},
			async openDatabase(open) {
				await putRules(project, open ? rules : CLOSED_RULES, !open);
			},
			async tell(code, till) {
				const root = `projects/${project}/databases/(default)/documents`;
				await call(
					"https://firestore.googleapis.com",
					false,
					`/v1/${root}/leagues/${code}/control/authority?updateMask.fieldPaths=server.resting&currentDocument.exists=true`,
					{
						method: "PATCH",
						body: JSON.stringify({
							fields: {
								server: {
									mapValue: {
										fields:
											till === undefined
												? {}
												: { resting: { integerValue: String(till) } },
									},
								},
							},
						}),
					},
				);
			},
			wake: (code, at) => askForCall(google, `/wake/${code}`, at),
			checkAt: (at) => askForCall(google, "/check", at, `check-${at}`),
			async idle() {
				const till = Date.now() + LAST_TURN_MS;
				while (busySince() > 0 && Date.now() < till) {
					await pause(200);
				}
			},
			pause,
			log,
		},
		{ ...cost, place: queue.location },
		(till) => {
			Atomics.store(shared, 1, BigInt(till ?? 0));
		},
	);

let lastLook = -Infinity;
let looking: Promise<void> | undefined;
const look = () => {
	if (!keeper) {
		return Promise.resolve();
	}
	if (!looking && Date.now() > lastLook + LOOK_AT_MOST_EVERY_MS) {
		looking = keeper
			.look()
			.catch((error) => {
				log("no look", { why: (error as Error).message });
			})
			.then(() => {
				lastLook = keeper.counted && keeper.comesBack ? Date.now() : -Infinity;
				looking = undefined;
				if (Atomics.load(shared, 1) > 0n && busySince() > 0) {
					bringDown("It went on when it was shut.");
				}
			});
	}
	return looking ?? Promise.resolve();
};

parentPort!.on("message", async (asked: number) => {
	if (asked === 0) {
		// (Only whether it's shut, which is quick.)
		await keeper?.resting().catch(() => {});
	} else {
		await look();
	}
	parentPort!.postMessage({
		asked,
		counted: keeper?.counted ?? false,
		comesBack: keeper?.comesBack ?? true,
	} satisfies Looked);
});
void look();
setInterval(look, LOOK_EVERY_MS);
