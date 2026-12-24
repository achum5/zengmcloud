// THE GAME'S UPDATES, taken in by the server itself. Every deploy of the game's
// site puts this server's newest build beside it (tools/build/buildServer.ts).
// After a wake-up the server looks what the site has, keeps a new one in the
// league's bucket, and goes down; the next to come up (start.ts) runs it.
//
// One that doesn't get through a wake-up in a few starts is given up for the
// one before it, till the site has another.

import { createHash } from "node:crypto";
import { readdir } from "node:fs/promises";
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
};

type State = {
	// The build this server was put on with. A new one starts all this over.
	image: string;
	// The build to run and the one before it (none: the image's own).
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
	private image: Build;
	private stateFile: string;
	private looked = -Infinity;
	private worked = false;

	constructor(files: Files, image: Build, service: string) {
		this.files = files;
		this.image = image;
		this.stateFile = `builds/${service}.json`;
	}

	private async state(): Promise<State> {
		const saved = await this.files.get(this.stateFile);
		try {
			const state = JSON.parse(Buffer.from(saved!).toString("utf8"));
			if (state.image === this.image.id) {
				return state;
			}
		} catch {
			// (None yet.)
		}
		return { image: this.image.id };
	}

	private save(state: State) {
		return this.files.put(
			this.stateFile,
			JSON.stringify(state),
			"application/json",
		);
	}

	private goBack({ image, now, before }: State): State {
		return { image, now: before, bad: now };
	}

	// The build to start now, and its code (none: it's the image's own).
	async pick(): Promise<{ id: string; code?: Uint8Array }> {
		let state = await this.state();
		if (state.now !== undefined && (state.tries ?? 0) >= GIVE_UP_AFTER) {
			state = this.goBack(state);
			await this.save(state);
		} else if (state.tries !== undefined) {
			state = { ...state, tries: state.tries + 1 };
			await this.save(state);
		}
		const { now } = state;
		const packed =
			now === undefined ? undefined : await this.files.get(buildFile(now));
		if (now === undefined || !packed) {
			return { id: this.image.id };
		}
		return { id: now, code: await promisify(gunzip)(packed) };
	}

	// It doesn't even start.
	async giveUp(id: string) {
		const state = await this.state();
		if (state.now === id) {
			await this.save(this.goBack(state));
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
	async look(
		site: string,
		running: string,
		dataDir: string,
		fetchFrom: typeof fetch = fetch,
	): Promise<boolean> {
		if (Date.now() < this.looked + LOOK_EVERY_MS) {
			return false;
		}
		this.looked = Date.now();
		const fetched = async (path: string) => {
			const response = await fetchFrom(`${site}/${path}`, {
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
			!/^[0-9a-f]{64}$/.test(id) ||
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
		const here = new Set(await readdir(dataDir));
		for (const name of data) {
			if (!here.has(name) && !(await this.files.has(dataFile(name)))) {
				const file = await fetched(`gen/${name}`);
				if (!name.endsWith(`-${fileHash(file.toString("utf8"))}.json`)) {
					throw new Error(`The site's ${name} isn't the one it says`);
				}
				await this.files.put(dataFile(name), file, "application/json");
			}
		}
		await this.files.put(buildFile(id), packed, "application/gzip");
		// (The one running has got through a wake-up: it's the one to go back
		// to. The image's own is always there.)
		const next: State = { image: state.image, now: id, tries: 0 };
		if (running !== state.image) {
			next.before = running;
		}
		if (id === state.image) {
			delete next.now;
			delete next.tries;
		}
		await this.save(next);
		for (const old of [state.now, state.before]) {
			if (old !== undefined && old !== next.now && old !== next.before) {
				await this.files.drop(buildFile(old));
			}
		}
		return true;
	}
}
