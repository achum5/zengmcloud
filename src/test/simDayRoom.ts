import {
	claimSimDaySlice,
	completeSimDayGames,
	releaseSimDaySlice,
	runsHeardOf,
	type SimDayAnswer,
	type SimDayClaimDoc,
	type SimDayRequest,
} from "../worker/core/sync/simDayClaimPolicy.ts";
import type { SyncTransport } from "../worker/core/sync/types.ts";

// A ROOM THAT IS ONLY ITS SIM-DAY FENCE: the one document, written by the real
// rules (simDayClaimPolicy.ts) as FirebaseTransport writes it, for as many
// devices as a test wants. `now` is the room's clock.
export class SimDayRoom {
	doc: SimDayClaimDoc | undefined;
	// When each run was last heard of (common/runBeat.ts).
	beats: Record<string, { at: number }> = {};
	now: () => number;

	constructor(now: () => number = Date.now) {
		this.now = now;
	}

	// (What Firestore would refuse to write.)
	private write(next: SimDayClaimDoc | undefined) {
		if (next) {
			const kept = structuredClone(next);
			if (
				Object.values(next).includes(undefined as any) ||
				next.slices?.some((slice) =>
					Object.values(slice).includes(undefined as any),
				)
			) {
				throw new Error("undefined in the fence document");
			}
			this.doc = kept;
		}
	}

	claim(
		holderId: string,
		{ run: holderRun, ...ask }: SimDayRequest,
		// (An older build says nothing more of itself than its claim.)
		{ heardOf = true }: { heardOf?: boolean } = {},
	): SimDayAnswer {
		const now = this.now();
		const { heard, kept } = runsHeardOf(this.beats, now, (at) => at);
		const result = claimSimDaySlice(this.doc, {
			...ask,
			holderId,
			holderRun,
			now,
			heard,
		});
		if ("refused" in result) {
			const { grant: _, ...why } = result.refused;
			return { granted: false, ...why };
		}
		this.write(result.doc);
		if (holderRun !== undefined && heardOf) {
			this.beats = { ...kept, [holderRun]: { at: now } };
		}
		return {
			granted: true,
			...(result.quiet ? { quiet: result.quiet } : {}),
		};
	}

	// A page's beat.
	beat(run: string) {
		this.beats[run] = { at: this.now() };
	}

	// A device's way in, noting what it asked and marked.
	device(clientId: string) {
		const asked: SimDayRequest[] = [];
		const done: { day: number; gids: number[] }[] = [];
		const released: string[] = [];
		const transport = {
			clientId,
			claimSimDay: async (ask) => {
				asked.push(ask);
				return this.claim(clientId, ask);
			},
			completeSimDay: async ({ run, ...who }) => {
				done.push({ day: who.day, gids: who.gids });
				this.write(
					completeSimDayGames(this.doc, {
						...who,
						holderId: clientId,
						holderRun: run,
					}),
				);
			},
			releaseSimDay: async ({ run, ...who }) => {
				released.push(who.id);
				this.write(
					releaseSimDaySlice(this.doc, {
						...who,
						holderId: clientId,
						holderRun: run,
					}),
				);
			},
		} satisfies Partial<SyncTransport>;
		return {
			transport: transport as unknown as SyncTransport,
			asked,
			done,
			released,
		};
	}
}
