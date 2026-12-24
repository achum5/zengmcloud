import type { OwnServer } from "../../../common/leagueServer.ts";
import { idb } from "../../db/index.ts";
import { g, logEvent } from "../../util/index.ts";
import { resolveSyncLocalName } from "./connect.ts";
import { syncDebugLog } from "./debugLog.ts";
import { type AnySyncEngine, getSyncEngine } from "./engineHolder.ts";
import { hashOf } from "./keyHash.ts";
import { leagueServer, type ServerKeys } from "./leagueServer.ts";
import { readyForLink } from "./roomKeeper.ts";

// A LEAGUE JUST PUT ONLINE GETS ITS SERVER: its owner's (server/), which from
// then on plays it, for whoever has the commissioner's key. It starts from the
// copy this device puts in the room for whoever joins. Asked for again after
// any trouble, a reload included, till the server says it's in charge; asked
// twice, it's the same as once.

const SOON_MS = 1000;
const LONGEST_PAUSE_MS = 15_000;
// It's said once, when it takes this long.
const SAY_SO_MS = 2 * 60_000;

let startingFor: AnySyncEngine | undefined;

export const startOnServer = async (
	{ url, key }: OwnServer,
	code: string,
	{ commissioner, team }: Required<ServerKeys>,
) => {
	const engine = getSyncEngine();
	if (!engine || engine === startingFor) {
		return;
	}
	startingFor = engine;
	const startedAt = Date.now();
	let said = false;
	let pause = SOON_MS;
	while (getSyncEngine() === engine && !leagueServer()) {
		let why;
		try {
			if (await readyForLink()) {
				const response = await fetch(`${url}/start/${code}`, {
					method: "POST",
					body: JSON.stringify({
						key,
						commissioner: await hashOf(commissioner),
						tid: g.get("userTid"),
						seat: {
							name: await resolveSyncLocalName(),
							key: await hashOf(team),
							uid: engine.clientId,
						},
						before: (await idb.meta.get("leagues", g.get("lid")))
							?.syncServerBefore,
					}),
				});
				// (The room says so next, and this is over.)
				why = response.ok ? undefined : `it said ${response.status}`;
			} else {
				why = "no copy yet";
			}
		} catch (error) {
			why = String(error);
		}
		syncDebugLog("server:start", { why });
		if (why && !said && Date.now() > startedAt + SAY_SO_MS) {
			said = true;
			logEvent({
				type: "error",
				text: "The league's server isn't answering yet. This device keeps trying.",
				saveToDb: false,
			});
		}
		await new Promise((resolve) => {
			setTimeout(resolve, pause);
		});
		pause = Math.min(pause * 2, LONGEST_PAUSE_MS);
	}
};
