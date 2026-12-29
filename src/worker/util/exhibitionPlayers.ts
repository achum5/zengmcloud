import type { Player, Team } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import local from "./local.ts";

// THE PLAYERS OF AN EXHIBITION GAME, from other leagues or none, kept in
// memory (local.exhibitionGamePlayers) while one is picked and played.
//
// Everything that shows a player finds him by his pid - his face, his
// ratings, whether he's watched - so an exhibition game's players have pids
// no league gives out, and new ones each time a season's teams are loaded:
// a pid is always the one man, whichever league is still open behind the
// game, whichever two seasons are picked.
const EXHIBITION_PIDS = 100_000_000;
// (More than any season has players.)
const PIDS_A_LOAD = 100_000;

export const isExhibitionPid = (pid: number) => pid >= EXHIBITION_PIDS;

let loads = 0;
export const nextExhibitionPids = () => {
	const first = EXHIBITION_PIDS + loads * PIDS_A_LOAD;
	loads += 1;
	return first;
};

export const exhibitionPlayer = (pid: number): Player | undefined =>
	local.exhibitionGamePlayers?.[pid];

// What his team wears that season, for his face's shirt. (His `tid` is his
// own league's, not one of the league's that is open.)
export type ExhibitionUniform = Partial<Pick<Team, "colors" | "jersey">>;
const uniforms = new Map<number, ExhibitionUniform>();

// Those from a league that shows their ratings to the tens digit only. (The
// open league's settings, or none, say nothing about it.)
const coarse = new Set<number>();
export const exhibitionRatingsCoarse = (pid: number) => coarse.has(pid);

export const exhibitionUniform = (pid: number) => uniforms.get(pid);

// Which players each side of the page has to pick from: the last season's
// let go of as the next one is in.
const bySide = new Map<number, number[]>();
export const keepExhibitionTeams = (
	side: number,
	teams: (ExhibitionUniform & {
		players: Player[];
		coarseRatings?: boolean;
	})[],
) => {
	const players = (local.exhibitionGamePlayers ??= {});
	for (const pid of bySide.get(side) ?? []) {
		delete players[pid];
		uniforms.delete(pid);
		coarse.delete(pid);
	}
	const pids: number[] = [];
	for (const { coarseRatings, colors, jersey, players: roster } of teams) {
		for (const p of roster) {
			players[p.pid] = p;
			uniforms.set(p.pid, { colors, jersey });
			if (coarseRatings) {
				coarse.add(p.pid);
			}
			pids.push(p.pid);
		}
	}
	bySide.set(side, pids);
};

// Players by pid, wherever they are from: the open league, or an exhibition
// game.
export const playersShown = async (
	pids: readonly number[],
): Promise<Player[]> => {
	const out = pids.filter(isExhibitionPid).flatMap((pid) => {
		const p = exhibitionPlayer(pid);
		return p ? [p] : [];
	});
	const inLeague = pids.filter((pid) => !isExhibitionPid(pid));
	if (inLeague.length > 0) {
		out.push(...(await idb.merged.players.getAll({ pids: inLeague })));
	}
	return out;
};

// Back in a league: no exhibition game on any more.
export const endExhibition = () => {
	if (!local.exhibitionGamePlayers) {
		return;
	}
	local.exhibitionGamePlayers = undefined;
	uniforms.clear();
	coarse.clear();
	bySide.clear();
	// (Set for its players - see api/exhibitionGame.ts.)
	local.playerOvrMeanStdStale = true;
};
