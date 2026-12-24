// THE GAME'S UPDATES, taken in by the server itself. Every deploy of the game's
// site puts this server's newest build beside it (tools/build/buildServer.ts).
// After a wake-up the server looks what the site has, keeps a new one in the
// league's bucket, and goes down; the next to come up (start.ts) runs it.
//
// One that doesn't get through a wake-up in a few starts is given up for the
// one before it, till the site has another. The first one comes from the site
// too: what a server is put on with is only what starts it (start.ts).

import { createHash } from "node:crypto";
import { promisify } from "node:util";
import { gunzip } from "node:zlib";
import { fileHash } from "../tools/build/fileHash.ts";
import type { Storage } from "./googleCalls.ts";

// What a build says about itself, beside it.
export type Build = {
	// The server's own file, by its hash.
	id: string;
	// The game's data files it asks for.
	data: string[];
	sport: string;
};

type State = {
	// The build to run and the one before it.
	now?: string;
	before?: string;
	// How often `now` has been started, till it has got through a wake-up.
	tries?: number;
	// The last one given up.
	bad?: string;
};

const GIVE_UP_AFTER = 3;
const LOOK_EVERY_MS = 5 * 60_000;

const buildFile = (id: string) => `builds/${id}.mjs.gz`;
export const dataFile = (name: string) => `builds/data/${name}`;
export const buildIdOf = (code: Uint8Array | string) =>
	createHash("sha256").update(code).digest("hex");

type Files = Pick<Storage, "get" | "has" | "put" | "drop">;

export class Builds {
	private files: Files;
	private site: string;
	private stateFile: string;
	private fetchFrom: typeof fetch;
	private looked = -Infinity;
	private worked = false;

	constructor(
		files: Files,
		site: string,
		service: string,
		fetchFrom: typeof fetch = (...args) => fetch(...args),
	) {
		this.files = files;
		this.site = site;
		this.stateFile = `builds/${service}.json`;
		this.fetchFrom = fetchFrom;
	}

	private async state(): Promise<State> {
		const saved = await this.files.get(this.stateFile);
		return saved ? JSON.parse(Buffer.from(saved).toString("utf8")) : {};
	}

	private save(state: State) {
		return this.files.put(
			this.stateFile,
			JSON.stringify(state),
			"application/json",
		);
	}

	// (With none before it, whatever else the site has - or it again: a server
	// has to run something.)
	private async goBack({ now, before }: State) {
		await this.save({ now: before, bad: now });
		if (before === undefined && !(await this.take().catch(() => false))) {
			await this.save({ now, tries: 0 });
		}
	}

	// The build to start now, and its code.
	async pick(): Promise<{ id: string; code: Uint8Array }> {
		let state = await this.state();
		if (state.now !== undefined && (state.tries ?? 0) >= GIVE_UP_AFTER) {
			await this.goBack(state);
			state = await this.state();
		}
		let packed =
			state.now === undefined
				? undefined
				: await this.files.get(buildFile(state.now));
		if (!packed) {
			await this.take();
			state = await this.state();
			packed = await this.files.get(buildFile(state.now!));
		}
		if (state.tries !== undefined) {
			await this.save({ ...state, tries: state.tries + 1 });
		}
		return { id: state.now!, code: await promisify(gunzip)(packed!) };
	}

	// It doesn't even start.
	async giveUp(id: string) {
		const state = await this.state();
		if (state.now === id) {
			await this.goBack(state);
		}
	}

	// It has got through a wake-up.
	async works(id: string) {
		if (this.worked) {
			return;
		}
		this.worked = true;
		const { tries, ...state } = await this.state();
		if (state.now === id && tries !== undefined) {
			await this.save(state);
		}
	}

	// Whether the site has a build other than this one, now kept for the next
	// server to start.
	async look(running: string): Promise<boolean> {
		if (Date.now() < this.looked + LOOK_EVERY_MS) {
			return false;
		}
		this.looked = Date.now();
		return this.take(running);
	}

	private async take(running?: string): Promise<boolean> {
		const fetched = async (path: string) => {
			const response = await this.fetchFrom(`${this.site}/${path}`, {
				signal: AbortSignal.timeout(60_000),
			});
			if (!response.ok) {
				throw new Error(`${path}: ${response.status}`);
			}
			return Buffer.from(await response.arrayBuffer());
		};

		const { id, data }: Build = JSON.parse(
			(await fetched("league-server/latest.json")).toString("utf8"),
		);
		if (
			id === running ||
			!/^[\da-f]{64}$/.test(id) ||
			!data.every((name) => /^[\w-]+\.json$/.test(name))
		) {
			return false;
		}
		const state = await this.state();
		if (id === state.bad) {
			return false;
		}
		const packed = await fetched(`league-server/${id}.mjs.gz`);
		if (buildIdOf(await promisify(gunzip)(packed)) !== id) {
			throw new Error("The site's build isn't the one it says");
		}
		for (const name of data) {
			if (!(await this.files.has(dataFile(name)))) {
				const file = await fetched(`gen/${name}`);
				if (!name.endsWith(`-${fileHash(file.toString("utf8"))}.json`)) {
					throw new Error(`The site's ${name} isn't the one it says`);
				}
				await this.files.put(dataFile(name), file, "application/json");
			}
		}
		await this.files.put(buildFile(id), packed, "application/gzip");
		// (The one running has got through a wake-up: it's the one to go back
		// to.)
		const next: State = {
			now: id,
			tries: 0,
			...(running === undefined ? {} : { before: running }),
		};
		await this.save(next);
		for (const old of [state.now, state.before]) {
			if (old !== undefined && old !== next.now && old !== next.before) {
				await this.files.drop(buildFile(old));
			}
		}
		return true;
	}
}
