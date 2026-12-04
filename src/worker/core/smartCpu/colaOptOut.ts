import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import logEvent from "../../util/logEvent.ts";
import helpers from "../../util/helpers.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { currentOutlook } from "../realisticFrontOffice/market.ts";
import {
	colaPaths,
	type LeagueOutlook,
} from "../realisticFrontOffice/outlook.ts";
import { timed } from "./clock.ts";
import { smartDecidesHere } from "./decidesHere.ts";
import { SmartView } from "./worth.ts";

// THE COLA OPT-OUT, for CPU teams. A team can sit out this season's COLA draw
// (the Draft Lottery page's button for a human): its pick goes by record
// among the teams not drawn, and its points lose the game's penalty after
// the draw - against the draw, where a top 4 pick costs it most of what it
// has built up (DRAFT_LOTTERY_FACTORS). With a stockpile and a weak class
// now, against stronger ones in the drafts ahead its points would carry it
// to, sitting out can be worth more. Weighed as every other move is: the
// team's franchise value as the outlook prices its picks along its points'
// path (colaPaths), in the draw and out of it; it sits out when that gains
// more than `minGain`. Decided as the lottery phase opens, before anybody can
// run the draw.

export const colaOptOutSettings = {
	on: true,
	// Titles sitting out has to gain.
	minGain: 0.002,
	// For a version-against-version run: only these teams may sit out.
	teams: undefined as Set<number> | undefined,
};

// What sitting out this season's draw does to a team, in titles: its
// franchise value out of it against in it.
export const optOutGain = async (outlook: LeagueOutlook, tid: number) => {
	const cola = outlook.cola;
	if (!cola?.pathFrom || !cola.path) {
		return undefined;
	}
	const inView = new SmartView(outlook, []);
	const h = await inView.holdingsOf(tid);
	const own = h.picks.some(
		(dp) =>
			dp.season === g.get("season") &&
			dp.round === 1 &&
			dp.originalTid === tid &&
			dp.pick <= 0,
	);
	if (!own) {
		// A first it no longer holds isn't in the draw anyway.
		return undefined;
	}
	const valueIn = inView.value(tid, h);
	const path = colaPaths({
		cola,
		...cola.pathFrom,
		optOut: new Set([tid]),
	});
	const out: LeagueOutlook = {
		...outlook,
		cola: { ...cola, path, matrices: new Map() },
		// Its picks priced afresh along the new path.
		pickLines: new Map(),
		pickYears: new WeakMap(),
		futurePicks: new Map(),
	};
	const outView = new SmartView(out, []);
	const valueOut = outView.value(tid, await outView.holdingsOf(tid));
	return valueOut - valueIn;
};

export const smartColaOptOuts = async () => {
	if (
		!colaOptOutSettings.on ||
		!smartVanillaOn() ||
		!smartDecidesHere() ||
		g.get("draftType") !== "cola" ||
		g.get("phase") !== PHASE.DRAFT_LOTTERY
	) {
		return;
	}
	await timed("cola opt-out", async () => {
		const userTids = g.get("spectator") ? [] : g.get("userTids");
		const teams = (await idb.cache.teams.getAll()).filter(
			(t) =>
				!t.disabled &&
				!userTids.includes(t.tid) &&
				t.draftLottery?.type === "cola" &&
				t.draftLottery.chances > 0 &&
				(!colaOptOutSettings.teams || colaOptOutSettings.teams.has(t.tid)),
		);
		if (teams.length === 0) {
			return;
		}
		const outlook = await currentOutlook();
		for (const t of teams) {
			if (t.draftLottery?.type !== "cola") {
				continue;
			}
			const gain = await optOutGain(outlook, t.tid);
			const optOut = gain !== undefined && gain > colaOptOutSettings.minGain;
			if (optOut === !!t.draftLottery.optOut) {
				continue;
			}
			if (optOut) {
				t.draftLottery.optOut = true;
				logEvent({
					type: "draftLottery",
					text: `The <a href="${helpers.leagueUrl([
						"roster",
						`${t.abbrev}_${t.tid}`,
						g.get("season"),
					])}">${t.name}</a> opted out of the draft lottery.`,
					showNotification: false,
					pids: [],
					tids: [t.tid],
					score: 0,
				});
			} else {
				delete t.draftLottery.optOut;
			}
			await idb.cache.teams.put(t);
		}
	});
};
