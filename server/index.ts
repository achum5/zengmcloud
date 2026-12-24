// The league's server, as Cloud Run runs it: one address, POST /wake/<room>,
// called by the GMs' devices after a move and by Cloud Tasks at the times the
// server itself asked for (host.ts).

import "./shims.ts";
import "../src/worker/index.ts";
import { createServer } from "node:http";
import { mayWake } from "./callers.ts";
import { GoogleRoom, type Google } from "./google.ts";
import { LeagueHost, type WakeReport } from "./host.ts";
import { takeOverHooks } from "./league.ts";

takeOverHooks();

const env = (name: string) => {
	const value = process.env[name];
	if (!value) {
		throw new Error(`${name} isn't set`);
	}
	return value;
};

const local = process.env.LOCAL_FIRESTORE
	? {
			firestore: env("LOCAL_FIRESTORE"),
			storage: env("LOCAL_STORAGE"),
			tasks: env("LOCAL_TASKS"),
		}
	: undefined;
const google: Google = {
	project: env("GOOGLE_CLOUD_PROJECT"),
	bucket: env("COPIES_BUCKET"),
	queue: { location: env("QUEUE_LOCATION"), name: env("QUEUE_NAME") },
	wakeUrl: env("WAKE_URL"),
	account: env("SERVICE_ACCOUNT"),
	hosts: local,
};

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
		answer(
			200,
			await wake(code, alarm === undefined ? undefined : Number(alarm)),
		);
	} catch (error) {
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
process.on("SIGTERM", () => {
	server.close(() => process.exit(0));
});
