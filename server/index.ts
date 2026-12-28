// The league's server, as Cloud Run runs it. POST /wake/<room> is called by the
// GMs' devices after a move and by Cloud Tasks at the times the server itself
// asked for (host.ts). The rest are for whoever has the key they go with:
// /start/<room> has a league just put online run here from then on, /end/<room>
// is the end of one, /leagues tells the server's owner what is on it and what it
// costs, and /key only says whether a key is this server's.

import { setDataElsewhere } from "./shims.ts";
import "../src/worker/index.ts";
import type { OwnersServer, ServerBill } from "../src/common/leagueServer.ts";
import { createServer, type IncomingMessage } from "node:http";
import { Builds, dataFile } from "./builds.ts";
import { mayWake } from "./callers.ts";
import { GoogleRoom } from "./google.ts";
import { Storage } from "./googleCalls.ts";
import { LeagueHost, NoLeague, type WakeReport } from "./host.ts";
import { takeOverHooks } from "./league.ts";
import { hashOfKey, isOwner } from "./key.ts";
import { isCommissioners } from "./people.ts";
import { putRules } from "./putRules.ts";
import { cost, google, local, ownerKey, service, site } from "./settings.ts";
import { billOf, monthStart } from "./spending.ts";
import { readUsage } from "./usage.ts";
import { Watch } from "./watch.ts";

declare const __ROOM_RULES: string;
declare const __GUARD: string;

// A turn that gets nowhere for this long never will. (A big league's slowest
// takes well under a minute.)
const watch = new Watch(__GUARD, {
	google,
	service,
	rules: __ROOM_RULES,
	cost,
	stuckAfterMs: 5 * 60_000,
});

takeOverHooks();
const files = new Storage(google);
setDataElsewhere((name) => files.get(dataFile(name)));

const log = (event: string, data: Record<string, unknown>) => {
	process.stdout.write(`${JSON.stringify({ message: event, ...data })}\n`);
};

// The game keeps one league in memory at a time, so one room is up at a time
// here, and one wake-up. Any that come meanwhile share the next one.
let up: { code: string; room: GoogleRoom; host: LeagueHost } | undefined;
let last: Promise<unknown> = Promise.resolve();
const waiting = new Map<
	string,
	{ report: Promise<WakeReport>; alarms: number[] }
>();

const open = (code: string) => {
	if (up?.code !== code) {
		const room = new GoogleRoom(google, code);
		const host = new LeagueHost(room, log);
		host.othersWait = () => queue.some((next) => next !== code);
		host.ownerKey = ownerKey;
		host.site = site;
		host.alive = () => {
			watch.alive();
		};
		host.mustStop = () => watch.shutTill !== undefined;
		up = { code, room, host };
	}
	return up;
};
// Whose turns are next, once what is going on now is done.
const queue: string[] = [];
// (The league that is up may only be waiting for the time something is due.)
const nudge = () => {
	up?.host.nudge();
};
const inTurn = <T>(code: string, run: () => Promise<T>): Promise<T> => {
	queue.push(code);
	const done = last.then(async () => {
		queue.shift();
		watch.alive();
		try {
			return await run();
		} finally {
			watch.done();
		}
	});
	last = done.catch(() => {});
	nudge();
	return done;
};

const wakeOnce = async (
	code: string,
	alarms: readonly number[],
): Promise<WakeReport> => {
	const started = performance.now();
	const cpu = process.cpuUsage();
	const { room } = open(code);
	const used = { ...room.used };
	try {
		telling.set(code, up!.host);
		const report = await up!.host.wake(alarms);
		const { user, system } = process.cpuUsage(cpu);
		log("wake", {
			code,
			...report,
			ms: Math.round(performance.now() - started),
			cpuMs: Math.round((user + system) / 1000),
			mb: Math.round(process.memoryUsage().rss / 1048576),
			reads: room.used.reads - used.reads,
			writes: room.used.writes - used.writes,
			kb: Math.round((room.used.bytes - used.bytes) / 1000),
		});
		return report;
	} catch (error) {
		up = undefined;
		if (error instanceof NoLeague) {
			await room.forgetEnded();
		}
		throw error;
	}
};

// (`alarm`: when it was asked for, for one of the league's own.)
const wake = (code: string, alarm: number | undefined) => {
	let next = waiting.get(code);
	if (!next) {
		const alarms: number[] = [];
		const report = inTurn(code, () => {
			waiting.delete(code);
			return wakeOnce(code, alarms);
		});
		next = { report, alarms };
		waiting.set(code, next);
	} else {
		// (Each GM's move, not only the first since it began to wait: the next
		// one stood there till the game that was due, up to 13 seconds.)
		nudge();
	}
	if (alarm !== undefined) {
		next.alarms.push(alarm);
	}
	return next.report;
};

// Whatever goes to its Discord is there, whichever league is up by then.
const telling = new Map<string, LeagueHost>();
const tellAll = async (code: string) => {
	if (await telling.get(code)?.newsTold()) {
		await wake(code, undefined);
	}
};

const end = (code: string, key: unknown) =>
	inTurn(code, async () => {
		const { room } = open(code);
		try {
			const { host } = await room.read();
			const isTheirs =
				typeof key === "string" &&
				host.people !== undefined &&
				isCommissioners(host.people, hashOfKey(key));
			if (!isTheirs && !isOwner(key, ownerKey)) {
				return false;
			}
			await room.end();
			log("end", { code });
			return true;
		} finally {
			up = undefined;
		}
	});

const bill = async (): Promise<ServerBill | undefined> => {
	if (cost) {
		try {
			const now = Date.now();
			return billOf(await readUsage(google.project, monthStart(now), now), {
				limit: cost.limit,
				place: google.queue.location,
			});
		} catch (error) {
			log("no bill", { why: (error as Error).message });
		}
	}
};

// (Each league there is has a copy of its own.)
const leagues = async () => {
	const codes = new Set(
		(await files.list("rooms/")).map((name) => name.split("/")[1]!),
	);
	const found = await Promise.all(
		[...codes].map((code) => new GoogleRoom(google, code).glance()),
	);
	return found.filter((league) => league !== undefined);
};

const start = (code: string, ...whose: Parameters<LeagueHost["begin"]>) =>
	inTurn(code, async () => {
		const { host } = open(code);
		try {
			return await host.begin(...whose);
		} catch (error) {
			up = undefined;
			throw error;
		}
	});

// This build, as start.ts knows it (none: it was started by hand).
const build = process.env.SERVER_BUILD;
const builds = build ? new Builds(files, site, service) : undefined;
// Whether a newer one is there for the next server to start with. (With
// nothing to do for the league: its copy is saved for that one first.)
let rulesSeenTo = local;
const lookForUpdate = async (works: boolean) => {
	if (!builds || !build) {
		return false;
	}
	try {
		if (works) {
			await builds.works(build);
			if (!rulesSeenTo) {
				rulesSeenTo = true;
				if (await putRules(google.project, __ROOM_RULES)) {
					log("rules", {});
				}
			}
		}
		if (queue.length > 0 || !(await builds.look(build))) {
			return false;
		}
		log("update", { build });
		if (works && up) {
			const { code, host } = up;
			await inTurn(code, () => host.packUp());
		}
		return true;
	} catch (error) {
		// (Looked for again after a later wake-up.)
		log("no update", { why: (error as Error).message });
		return false;
	}
};
const goDown = () => {
	server.close(() => process.exit(0));
	server.closeIdleConnections();
};

const readBody = async (request: IncomingMessage): Promise<any> => {
	let text = "";
	for await (const chunk of request.setEncoding("utf8")) {
		text += chunk;
		if (text.length > 10_000) {
			return {};
		}
	}
	try {
		return JSON.parse(text) ?? {};
	} catch {
		return {};
	}
};

const HASH = /^[\da-f]{64}$/;
const CODE = /^[\w-]{1,100}$/;
// Whoever starts it, as the GM of a team in it.
const isSeat = (seat: any): seat is Parameters<LeagueHost["begin"]>[2] =>
	typeof seat?.name === "string" &&
	HASH.test(seat.key) &&
	typeof seat.uid === "string";

const answerTo = async (
	request: IncomingMessage,
): Promise<{ status: number; body?: unknown; woke?: boolean }> => {
	const [, what, code, alarm] =
		/^\/(\w+)(?:\/([\w-]{1,100}))?(?:\?at=(\d{1,15}))?$/.exec(
			request.url ?? "",
		) ?? [];
	if (request.method !== "POST") {
		return { status: 404 };
	}
	if ((what === "wake" && code) || (what === "check" && !code)) {
		if (!local && !(await mayWake(request.headers.authorization, google))) {
			return { status: 401 };
		}
		if (!code) {
			// (Google's timer asks again until the next look is sure to come.)
			const { comesBack } = await watch.look();
			return { status: comesBack ? 200 : 503 };
		}
		await watch.ready;
		if (watch.shutTill !== undefined) {
			// (Each league is woken once it's open again.)
			return { status: 204 };
		}
		const body = await wake(
			code,
			alarm === undefined ? undefined : Number(alarm),
		);
		// (Google has the server think only while somebody waits for an answer.)
		await tellAll(code);
		return { status: 200, body, woke: true };
	}
	const { key, commissioner, tid, seat, before } = await readBody(request);
	if (what === "key" && !code) {
		if (!isOwner(key, ownerKey)) {
			return { status: 403 };
		}
		// (The setup waits for it to know what it costs.)
		const { counted } = await watch.look();
		return { status: 200, body: { counted } };
	}
	if (what === "leagues" && !code) {
		if (!isOwner(key, ownerKey)) {
			return { status: 403 };
		}
		const body: OwnersServer = {
			leagues: await leagues(),
			bill: await bill(),
		};
		return { status: 200, body };
	}
	if (what === "start" && code) {
		if (!isOwner(key, ownerKey)) {
			return { status: 403 };
		}
		await watch.ready;
		if (watch.shutTill !== undefined) {
			return { status: 503 };
		}
		if (
			!HASH.test(commissioner) ||
			!Number.isInteger(tid) ||
			!isSeat(seat) ||
			!(before === undefined || CODE.test(before))
		) {
			return { status: 400 };
		}
		const why = await start(code, commissioner, tid, seat, before);
		if (why !== undefined) {
			return { status: 409, body: { why } };
		}
		return { status: 200, body: await wake(code, undefined), woke: true };
	}
	if (what === "end" && code) {
		return { status: (await end(code, key)) ? 200 : 403 };
	}
	return { status: 404 };
};

const server = createServer(async (request, response) => {
	response.setHeader("Access-Control-Allow-Origin", "*");
	response.setHeader("Access-Control-Allow-Headers", "Authorization");
	const answer = (status: number, body: unknown = {}) => {
		response.writeHead(status, { "Content-Type": "application/json" });
		response.end(JSON.stringify(body));
	};
	if (request.method === "OPTIONS") {
		return answer(204);
	}
	try {
		const { status, body, woke } = await answerTo(request);
		if (woke && (await lookForUpdate(true))) {
			response.setHeader("Connection", "close");
			response.on("finish", goDown);
		}
		answer(status, body);
	} catch (error) {
		if (error instanceof NoLeague) {
			// (And Cloud Tasks stays away.)
			return answer(204);
		}
		// (Cloud Tasks comes again. What went wrong may be put right in the next
		// build.)
		console.error("It failed", error);
		if (await lookForUpdate(false)) {
			response.setHeader("Connection", "close");
			response.on("finish", goDown);
		}
		answer(500);
	}
});
// (Somebody who never finishes asking would keep it up.)
server.requestTimeout = 15_000;
server.headersTimeout = 10_000;
server.listen(Number(process.env.PORT ?? 8080), () => {
	log("up", {
		ms: Math.round(process.uptime() * 1000),
		mb: Math.round(process.memoryUsage().rss / 1048576),
	});
});
process.on("SIGTERM", goDown);
