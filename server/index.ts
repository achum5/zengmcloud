// The league's server, as Cloud Run runs it: one address, POST /wake/<room>,
// called by the GMs' devices after a move and by Cloud Tasks at the times the
// server itself asked for (host.ts).

import { setDataElsewhere } from "./shims.ts";
import "../src/worker/index.ts";
import { createServer } from "node:http";
import { Builds, dataFile } from "./builds.ts";
import { mayWake } from "./callers.ts";
import { GoogleRoom, NoLeague } from "./google.ts";
import { Storage } from "./googleCalls.ts";
import { LeagueHost, type WakeReport } from "./host.ts";
import { takeOverHooks } from "./league.ts";
import { dataDir, google, local, service, site } from "./settings.ts";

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

const wakeOnce = async (
	code: string,
	alarms: readonly number[],
): Promise<WakeReport> => {
	const started = performance.now();
	const cpu = process.cpuUsage();
	if (up?.code !== code) {
		const room = new GoogleRoom(google, code);
		up = { code, room, host: new LeagueHost(room, log) };
	}
	const used = { ...up.room.used };
	try {
		const report = await up.host.wake(alarms);
		const { user, system } = process.cpuUsage(cpu);
		log("wake", {
			code,
			...report,
			ms: Math.round(performance.now() - started),
			cpuMs: Math.round((user + system) / 1000),
			mb: Math.round(process.memoryUsage().rss / 1048576),
			reads: up.room.used.reads - used.reads,
			writes: up.room.used.writes - used.writes,
			kb: Math.round((up.room.used.bytes - used.bytes) / 1000),
		});
		return report;
	} catch (error) {
		up = undefined;
		throw error;
	}
};

// (`alarm`: when it was asked for, for one of the league's own.)
const wake = (code: string, alarm: number | undefined) => {
	let next = waiting.get(code);
	if (up?.code === code) {
		up.host.nudge();
	}
	if (!next) {
		const alarms: number[] = [];
		const report = last.then(() => {
			waiting.delete(code);
			return wakeOnce(code, alarms);
		});
		next = { report, alarms };
		waiting.set(code, next);
		last = report.catch(() => {});
	}
	if (alarm !== undefined) {
		next.alarms.push(alarm);
	}
	return next.report;
};

// This build, as start.ts knows it (none: it was started by hand).
const build = process.env.SERVER_BUILD;
const builds = build
	? new Builds(
			files,
			{ id: process.env.IMAGE_BUILD ?? build, data: [] },
			service,
		)
	: undefined;
// Whether a newer one is there for the next server to start with. (With
// nothing to do for the league: its copy is saved for that one first.)
const lookForUpdate = async () => {
	if (!builds || !build) {
		return false;
	}
	try {
		await builds.works(build);
		if (waiting.size > 0 || !(await builds.look(site, build, dataDir))) {
			return false;
		}
		log("update", { build });
		const packing = last.then(() => up?.host.packUp());
		last = packing.catch(() => {});
		await packing;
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
	const [, code, alarm] =
		/^\/wake\/([\w-]{1,100})(?:\?at=(\d{1,15}))?$/.exec(request.url ?? "") ??
		[];
	if (request.method !== "POST" || !code) {
		return answer(404);
	}
	if (!local && !(await mayWake(request.headers.authorization, google))) {
		return answer(401);
	}
	try {
		const report = await wake(
			code,
			alarm === undefined ? undefined : Number(alarm),
		);
		if (await lookForUpdate()) {
			response.setHeader("Connection", "close");
			response.on("finish", goDown);
		}
		answer(200, report);
	} catch (error) {
		if (error instanceof NoLeague) {
			// (And Cloud Tasks stays away.)
			return answer(204);
		}
		// (Cloud Tasks comes again.)
		console.error("Wake failed", error);
		answer(500);
	}
});
server.listen(Number(process.env.PORT ?? 8080), () => {
	log("up", {
		ms: Math.round(process.uptime() * 1000),
		mb: Math.round(process.memoryUsage().rss / 1048576),
	});
});
process.on("SIGTERM", goDown);
