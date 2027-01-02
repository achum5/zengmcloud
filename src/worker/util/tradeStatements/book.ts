import { PHASE } from "../../../common/constants.ts";
import type {
	DiscriminateUnion,
	EventBBGM,
	GameAttributesLeague,
	TradeEventAsset,
} from "../../../common/types.ts";
import { gaveIn, giverOf, mainGiver } from "../../../common/tradeSides.ts";
import { newLedger, statementOf } from "./statement.ts";
import { storyOf, type Earlier, type Side } from "./story.ts";
import { voiceOf } from "./voices.ts";

// EVERY STATEMENT OF A YEAR, made in the order the trades were: what a team
// says depends on what it, and everybody else, has said already, so it isn't
// said again. Always the same for the same trades, on every device - nothing
// is saved but the facts (event.reasons), and Math.random is left alone.

export type TradeEvent = DiscriminateUnion<EventBBGM, "type", "trade">;
type RumorEvent = EventBBGM & {
	rumor?: { tier: number; seller?: number; buyer?: number };
};

const piecesOf = (assets: TradeEventAsset[]) => ({
	players: assets.filter((asset) => "pid" in asset),
	picks: assets.filter((asset) => "dpid" in asset),
});

// A deal is still on people's minds this long.
const recent = (then: TradeEvent, now: TradeEvent) =>
	then.season === now.season ||
	(then.season === now.season - 1 && (then.phase ?? 0) > PHASE.PLAYOFFS);

export const statementsOf = (
	// The league's events of the year asked about and the one before.
	events: readonly EventBBGM[],
	{
		gender,
		teamName,
	}: {
		gender: GameAttributesLeague["gender"];
		// "Cavaliers"
		teamName: (tid: number, season: number) => string | undefined;
	},
): Map<number, (string | undefined)[]> => {
	// What each team in a trade said, in event.tids order.
	const out = new Map<number, (string | undefined)[]>();
	const ledger = newLedger();
	const rumors: RumorEvent[] = [];
	// The best player each side got and gave in each trade so far, where its
	// reasons say.
	const moves: {
		event: TradeEvent;
		tid: number;
		got?: string;
		gave?: string;
	}[] = [];
	for (const event of [...events].sort((a, b) => a.eid - b.eid)) {
		if (event.type === "rumor") {
			rumors.push(event as RumorEvent);
		}
		if (
			event.type !== "trade" ||
			!event.reasons ||
			!event.teams ||
			event.phase === undefined
		) {
			continue;
		}
		const said: (string | undefined)[] = event.tids.map(() => undefined);
		const pids = event.pids;
		const talks = rumors.findLast(
			(e) =>
				(e.rumor?.tier ?? 0) >= 2 &&
				e.season >= event.season - 1 &&
				e.rumor?.buyer !== undefined &&
				event.tids.includes(e.rumor.buyer) &&
				event.tids.includes(e.rumor.seller ?? -1) &&
				!!e.pids?.some((pid) => pids.includes(pid)),
		)?.rumor;
		const nameOf = (tid: number | undefined) => {
			const name = tid === undefined ? tid : teamName(tid, event.season);
			return name && `the ${name}`;
		};
		const news: typeof moves = [];
		for (const [i, tid] of event.tids.entries()) {
			const reasons = event.reasons[i];
			if (!reasons) {
				continue;
			}
			const earlier = (of: "got" | "gave"): Earlier | undefined => {
				const move = moves.findLast(
					(m) => m.tid === tid && m[of] && recent(m.event, event),
				);
				return (
					move && {
						name: move[of]!,
						season: move.event.season,
						phase: move.event.phase!,
					}
				);
			};
			const gave = gaveIn(event, tid);
			// Who it traded with: with more than one, the one its best player went to.
			const best = [...reasons.gives].sort(
				(a, b) => a.leagueRank - b.leagueRank,
			)[0];
			const them =
				gave.find(({ asset }) => "pid" in asset && asset.pid === best?.pid)
					?.toTid ?? mainGiver(event, i);
			const haulBy = new Set(
				event.teams[i]!.assets.filter(
					(asset) => "dpid" in asset && asset.round === 1,
				).map((asset) => giverOf(event.tids, i, asset)),
			);
			const side: Side = {
				reasons,
				got: piecesOf(event.teams[i]!.assets),
				gave: piecesOf(gave.map(({ asset }) => asset)),
				season: event.season,
				phase: event.phase,
				gender,
				them: nameOf(them),
				haulBy: haulBy.size === 1 ? nameOf([...haulBy][0]) : undefined,
				moved: earlier("gave"),
				added: earlier("got"),
				talked: nameOf(
					talks?.buyer === tid
						? talks.seller
						: talks?.seller === tid
							? talks.buyer
							: undefined,
				),
			};
			const story = storyOf(side);
			said[i] =
				statementOf({
					story,
					voice: voiceOf(tid),
					tid,
					seed: event.eid * 2 + i,
					ledger,
				}) || undefined;
			news.push({
				event,
				tid,
				got: story.kind === "buyer" ? story.inn?.name : undefined,
				gave: story.kind === "seller" ? story.out?.name : undefined,
			});
		}
		moves.push(...news);
		out.set(event.eid, said);
	}
	return out;
};
