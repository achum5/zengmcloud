// VERCEL'S IGNORED BUILD STEP (vercel.json "ignoreCommand"). bbgmcloud and
// fbgmcloud are two Vercel projects on this one repo, so every push built
// both. Football barely changes, so fbgmcloud builds about once a day: the
// first push at least DAY_MS after its live build, or any push whose commit
// message has FOOTBALL_NOW. No football previews. Basketball always builds.
//
// Runs before `pnpm install`: node built-ins only, nothing from the repo
// that needs a package.

import { execFileSync } from "node:child_process";

// (Same as FOLDER and KEPT_FILENAME in the build, checked by the test.)
export const KEPT_PATH = "gen/kept.json";
export const DAY_MS = 22 * 60 * 60 * 1000;
export const FOOTBALL_NOW = "[fbgm]";

type Env = Record<string, string | undefined>;

export const isFootball = (env: Env) =>
	env.SPORT === "football" ||
	(env.VERCEL_PROJECT_PRODUCTION_URL ?? "").startsWith("fbgm") ||
	(env.VERCEL_URL ?? "").startsWith("fbgm");

// The live build's time: the newest time in its kept.json (each build stamps
// its own files with the time it was built).
export const liveBuildTime = (kept: unknown) => {
	const files = (kept as { files?: unknown } | undefined)?.files;
	if (!files || typeof files !== "object") {
		return undefined;
	}
	const times = Object.values(files).filter(
		(time): time is number => typeof time === "number",
	);
	return times.length > 0 ? Math.max(...times) : undefined;
};

// True builds, false skips. Anything unknown builds.
export const shouldBuild = (
	env: Env,
	now: number,
	liveTime: number | undefined,
) => {
	if (!isFootball(env)) {
		return true;
	}
	if (env.VERCEL_ENV !== "production") {
		return false;
	}
	if ((env.VERCEL_GIT_COMMIT_MESSAGE ?? "").includes(FOOTBALL_NOW)) {
		return true;
	}
	return liveTime === undefined || now - liveTime >= DAY_MS;
};

const fetchLiveTime = async (env: Env) => {
	if (!env.VERCEL_PROJECT_PRODUCTION_URL) {
		return undefined;
	}
	try {
		const response = await fetch(
			`https://${env.VERCEL_PROJECT_PRODUCTION_URL}/${KEPT_PATH}`,
			{ signal: AbortSignal.timeout(10_000) },
		);
		const type = response.headers.get("content-type") ?? "";
		if (!response.ok || !/json/.test(type)) {
			return undefined;
		}
		return liveBuildTime(await response.json());
	} catch {
		return undefined;
	}
};

// Or when the commit of this project's last real deploy was made (Vercel's
// VERCEL_GIT_PREVIOUS_SHA; its clone is shallow, so fetch that one commit).
const previousCommitTime = (env: Env) => {
	const sha = env.VERCEL_GIT_PREVIOUS_SHA;
	if (!sha || !/^[\da-f]{40}$/.test(sha)) {
		return undefined;
	}
	const commitTime = () => {
		const seconds = Number(
			execFileSync("git", ["log", "-1", "--format=%ct", sha], {
				encoding: "utf8",
				stdio: ["ignore", "pipe", "ignore"],
			}).trim(),
		);
		return seconds > 0 ? seconds * 1000 : undefined;
	};
	try {
		return commitTime();
	} catch {}
	if (!env.VERCEL_GIT_REPO_OWNER || !env.VERCEL_GIT_REPO_SLUG) {
		return undefined;
	}
	try {
		execFileSync(
			"git",
			[
				"fetch",
				"--quiet",
				"--depth=1",
				"--filter=blob:none",
				`https://github.com/${env.VERCEL_GIT_REPO_OWNER}/${env.VERCEL_GIT_REPO_SLUG}.git`,
				sha,
			],
			{ stdio: "ignore", timeout: 30_000 },
		);
		return commitTime();
	} catch {
		return undefined;
	}
};

export const main = async () => {
	const env = process.env;
	const football = isFootball(env);
	const liveTime =
		football && env.VERCEL_ENV === "production"
			? ((await fetchLiveTime(env)) ?? previousCommitTime(env))
			: undefined;
	const now = Date.now();
	const build = shouldBuild(env, now, liveTime);
	const age =
		liveTime === undefined
			? "unknown"
			: `${((now - liveTime) / 3_600_000).toFixed(1)} h`;
	console.log(
		`${football ? "Football" : "Basketball"} ${env.VERCEL_ENV ?? "local"} (production URL ${env.VERCEL_PROJECT_PRODUCTION_URL ?? "unset"}, previous SHA ${env.VERCEL_GIT_PREVIOUS_SHA || "unset"}), live build age ${age}: ${build ? "building" : "skipped (football builds about once a day)"}`,
	);
	// Vercel: exit 0 skips the deployment, exit 1 builds it.
	process.exit(build ? 1 : 0);
};
