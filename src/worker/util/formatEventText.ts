import { PHASE } from "../../common/constants.ts";
import { howPhrases } from "../../common/signingHow.ts";
import { giverOf, isMultiTeam, teamsInWords } from "../../common/tradeSides.ts";
import type {
	DraftPickSeason,
	EventBBGM,
	Player,
	TradeEventTeams,
} from "../../common/types.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import helpers from "./helpers.ts";
import {
	legacyCollegeEventText,
	schoolSigningText,
} from "./collegeEventText.ts";

type PlayerAsset = {
	pid: number;
	name: string;
};
type PickAsset = {
	dpid: number;
	season: DraftPickSeason;
	round: number;
	originalTid: number;
};

export const assetIsPlayer = (
	asset: PlayerAsset | PickAsset,
): asset is PlayerAsset => {
	return "pid" in asset && asset.pid !== undefined;
};

export const getPlayerFromPick = async (dp: PickAsset) => {
	let p: Player | undefined;

	if (
		typeof dp.season === "number" &&
		(dp.season < g.get("season") ||
			(dp.season === g.get("season") && g.get("phase") >= PHASE.DRAFT))
	) {
		for await (const { value: p2 } of idb.league
			.transaction("players")
			.store.index("draft.year, retiredYear")
			.iterate(IDBKeyRange.bound([dp.season], [dp.season, Infinity]), "prev")) {
			if (p2.draft.dpid === dp.dpid) {
				p = p2;
				break;
			}
		}
	}

	return p;
};

const formatPick = async (
	dp: PickAsset,
	tidTradedAway: number,
	tradeSeason: number,
) => {
	const details = [];

	// Show abbrev only if it's another team's pick
	if (tidTradedAway !== dp.originalTid) {
		const season = typeof dp.season === "number" ? dp.season : tradeSeason;
		const teamInfo = await getTeamInfoBySeason(dp.originalTid, season);
		if (teamInfo) {
			const pickAbbrev = teamInfo.abbrev;
			details.push(
				`<a href="${helpers.leagueUrl([
					"roster",
					`${pickAbbrev}_${dp.originalTid}`,
					season,
				])}">${pickAbbrev}</a>`,
			);
		} else {
			details.push("???");
		}
	}

	// Has the draft already happened? If so, fill in the player
	const p = await getPlayerFromPick(dp);
	if (p) {
		details.push(
			`became <a href="${helpers.leagueUrl(["player", p.pid])}">${
				p.firstName
			} ${p.lastName}</a>`,
		);
	}

	let seasonDescription;
	if (dp.season === "fantasy") {
		seasonDescription = `${tradeSeason} fantasy draft`;
	} else if (dp.season === "expansion") {
		seasonDescription = `${tradeSeason} expansion draft`;
	} else {
		seasonDescription = dp.season;
	}
	return `a ${seasonDescription} ${helpers.ordinal(dp.round)} round pick${
		details.length > 0 ? ` (${details.join(", ")})` : ""
	}`;
};

const formatAssets = async (
	assets: TradeEventTeams[number]["assets"],
	// Whoever gave it up.
	tidTradedAway: (asset: TradeEventTeams[number]["assets"][number]) => number,
	tradeSeason: number,
) => {
	const strings: string[] = [];
	for (const asset of assets) {
		if (assetIsPlayer(asset)) {
			strings.push(
				`<a href="${helpers.leagueUrl(["player", asset.pid])}">${
					asset.name
				}</a>`,
			);
		} else {
			strings.push(await formatPick(asset, tidTradedAway(asset), tradeSeason));
		}
	}

	return inAList(strings);
};

// "nothing", "a", "a and b", "a, b, and c"
const inAList = (strings: string[]) =>
	strings.length === 0
		? "nothing"
		: strings.length <= 2
			? strings.join(" and ")
			: `${strings.slice(0, -1).join(", ")}, and ${strings.at(-1)}`;

export const formatEventText = async (event: EventBBGM) => {
	if (event.type === "trade" && event.teams) {
		const { season, teams, tids } = event;
		const teamLink = async (tid: number) => {
			const teamInfo = await getTeamInfoBySeason(tid, season);
			return teamInfo
				? `<a href="${helpers.leagueUrl([
						"roster",
						`${teamInfo.abbrev}_${tid}`,
						season,
					])}">${teamInfo.name}</a>`
				: "???";
		};
		// What a team got
		const got = (side: number) =>
			formatAssets(
				teams[side]!.assets,
				(asset) => giverOf(tids, side, asset),
				season,
			);

		let text;
		if (isMultiTeam(tids)) {
			const received = [];
			for (const [side, tid] of tids.entries()) {
				received.push(`the ${await teamLink(tid)} received ${await got(side)}`);
			}
			text = `In a ${teamsInWords(tids.length)} trade, ${inAList(received)}`;
		} else {
			// assets is indexed on the receiving teams, so swap indexes when making text about the former teams
			text = `The ${await teamLink(tids[1])} traded ${await got(0)} to the ${await teamLink(tids[0])} for ${await got(1)}`;
		}

		return `${text}. <a href="${helpers.leagueUrl([
			"trade_summary",
			event.eid,
		])}">(Details)</a>`;
	}
	if (
		(event.type === "freeAgent" || event.type === "reSigned") &&
		event.text === undefined
	) {
		// (A school's signing: NIL, no contract - collegeEventText.ts.)
		if (event.college) {
			return schoolSigningText(event);
		}

		const signedOrReSigned = event.how?.extension
			? "extended"
			: event.type === "reSigned"
				? "re-signed"
				: "signed";

		const tid = event.tids[0];

		const teamInfo = await getTeamInfoBySeason(tid, event.season);
		const teamName = teamInfo
			? `<a href="${helpers.leagueUrl([
					"roster",
					`${teamInfo.abbrev}_${tid}`,
					event.season,
				])}">${teamInfo.name}</a>`
			: "???";

		const p = await idb.merged.players.get(event.pids[0]);
		const playerName = p
			? `<a href="${helpers.leagueUrl([
					"player",
					p.pid,
				])}">${p.firstName} ${p.lastName}</a>`
			: "???";

		// Realistic front offices' contract rules: how, in a few words.
		const how = howPhrases(event.how);

		return `The ${teamName} ${signedOrReSigned} ${playerName} for ${helpers.formatCurrency(
			event.contract!.amount / 1000,
			"M",
		)}/year through ${event.contract!.exp}${how.length > 0 ? ` (${how.join(", ")})` : ""}.`;
	}

	if (event.type === "sisyphus") {
		const teamNames = [];

		for (const tid of event.tids) {
			const teamInfo = await getTeamInfoBySeason(tid, event.season);
			teamNames.push(
				teamInfo
					? `<a href="${helpers.leagueUrl([
							"roster",
							`${teamInfo.abbrev}_${tid}`,
							event.season,
						])}">${teamInfo.name}</a>`
					: "???",
			);
		}

		const p = await idb.merged.players.get(event.pids[0]);
		const playerName = p
			? `<a href="${helpers.leagueUrl(["player", p.pid])}">${p.firstName} ${
					p.lastName
				}</a>`
			: "???";

		return `Sisyphus Mode sent ${playerName} from the ${teamNames[1]} to the ${
			teamNames[0]
		} after the ${teamNames[event.wonTitle ? 1 : 0]} won the title.`;
	}

	const legacy = await legacyCollegeEventText(event);
	if (legacy !== undefined) {
		return legacy;
	}

	if (event.text) {
		return helpers.correctLinkLid(g.get("lid"), event.text);
	}

	return "";
};
