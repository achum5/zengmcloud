import { PHASE } from "../../common/constants.ts";
import { helpers } from "../../common/helpers.ts";
import type {
	DraftPickSeason,
	GameAttributesLeague,
	Phase,
	TradeReasons,
	TradeReasonsPlayer,
} from "../../common/types.ts";

// A TEAM'S EXPLANATION OF ITS TRADE, the way its general manager would give it
// to the media: measured, courteous, and only what the team really went by
// (event.reasons, smartCpu/tradeReasons.ts). Every sentence below is said only
// where the numbers it stands for say so. A team never says its odds or its
// price out loud, but it doesn't make up a reason either.
//
// The same trade always reads the same: the wording is picked by the trade's
// own number.

type Assets = {
	players: {
		pid: number;
		name: string;
		contract: { amount: number; exp: number };
	}[];
	picks: {
		dpid: number;
		season: DraftPickSeason;
		round: number;
		originalTid: number;
	}[];
};

// Title chances that make a season one to win in, and one with a shot; and how
// little a season's can move for a deal not to have changed it.
const CONTENDER = 0.05;
const SHOT = 0.02;
const HARDLY = 0.01;
// A chance of re-signing a team can't count on, and one it can.
const UNSURE = 0.6;
const SURE = 0.75;
// Places on a team: who starts, who plays, and who dresses.
const STARTS = 5;
const PLAYS = 9;
const ROSTERED = 13;
// The league's best players, and those good enough to play anywhere.
const STAR = 30;
const GOOD = 150;

const listOf = (parts: string[]) =>
	parts.length <= 2
		? parts.join(" and ")
		: `${parts.slice(0, -1).join(", ")}, and ${parts.at(-1)}`;

const NUMBERS = [
	"no",
	"one",
	"two",
	"three",
	"four",
	"five",
	"six",
	"seven",
	"eight",
	"nine",
	"ten",
];
const count = (n: number) => NUMBERS[n] ?? String(n);
const upper = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);

export const explainTrade = ({
	reasons,
	got,
	gave,
	season,
	phase,
	seed,
	gender,
}: {
	reasons: TradeReasons;
	got: Assets;
	gave: Assets;
	season: number;
	phase: Phase;
	// Always the same for this side of this trade.
	seed: number;
	gender: GameAttributesLeague["gender"];
}): string => {
	const { before, after, best, record } = reasons;
	const he = helpers.pronoun(gender, "he");
	const He = helpers.pronoun(gender, "He");
	const him = helpers.pronoun(gender, "him");
	const his = helpers.pronoun(gender, "his");
	const His = helpers.pronoun(gender, "His");

	// One of the ways to say a thing, this trade's.
	let slot = 0;
	const say = (...ways: (string | false)[]) => {
		const open = ways.filter((way) => way !== false);
		slot += 1;
		let h = (seed % 0xfffffffb) ^ Math.imul(slot, 0x9e3779b1);
		for (const by of [0x85ebca6b, 0xc2b2ae35, 0x27d4eb2f]) {
			h = Math.imul(h ^ (h >>> 15), by);
		}
		return open[((h ^ (h >>> 16)) >>> 0) % open.length]!;
	};
	const sentences: string[] = [];
	const add = (x: string | undefined) => {
		if (x) {
			sentences.push(x);
		}
	};

	// (A name can end a sentence with its own period: "Jr.")
	const spoken = () => sentences.join(" ").replaceAll("..", ".");

	// This season's title is still to be won, or the next is the first.
	const thisYear = reasons.from === season;
	const soonest = thisYear ? "this season" : "next season";
	const offseason = phase > PHASE.PLAYOFFS || phase === PHASE.PRESEASON;
	const change = (y: number) => (after[y] ?? 0) - (before[y] ?? 0);
	const near = change(0) + change(1);
	let later = 0;
	for (let y = 2; y < after.length; y++) {
		later += change(y);
	}

	type Row = TradeReasonsPlayer & Assets["players"][number];
	const rows = (players: TradeReasonsPlayer[], assets: Assets): Row[] =>
		players
			.flatMap((p) => {
				const asset = assets.players.find((x) => x.pid === p.pid);
				return asset ? [{ ...p, ...asset }] : [];
			})
			.sort((a, b) => a.leagueRank - b.leagueRank);
	const gets = rows(reasons.gets, got);
	const gives = rows(reasons.gives, gave);
	const out = gives[0];
	const inn = gets[0];
	const last = (p: { name: string }) =>
		p.name.split(" ").slice(1).join(" ") || p.name;
	// Young, wanted, and expected to be a lot better than he is.
	const prospect = (p: Row) =>
		p.age <= 23 && p.growth >= 5 && p.leagueRank <= 2 * GOOD;
	const yearsLeft = (p: Row) => p.contract.exp - season;
	const owed = (p: Row) =>
		`$${Math.max(1, Math.round(p.contract.amount / 1000))} million a year through ${p.contract.exp}`;

	const numberOf = (dp: Assets["picks"][number]) => reasons.picks?.[dp.dpid];
	const picksText = (picks: Assets["picks"]) => {
		const parts: string[] = [];
		const known = picks.filter((dp) => numberOf(dp) !== undefined);
		if (known.length > 0) {
			parts.push(
				`the ${listOf(known.map((dp) => `No. ${numberOf(dp)}`))} ${known.length > 1 ? "picks" : "pick"}`,
			);
		}
		for (const [round, word] of [
			[1, "first-round"],
			[2, "second-round"],
		] as const) {
			const n = picks.filter(
				(dp) => dp.round === round && !known.includes(dp),
			).length;
			if (n > 0) {
				parts.push(n === 1 ? `a ${word} pick` : `${count(n)} ${word} picks`);
			}
		}
		return listOf(parts);
	};
	const firstsIn = got.picks.filter((dp) => dp.round === 1);
	const firstsOut = gave.picks.filter((dp) => dp.round === 1);

	const thanks = (p: Row) =>
		(p.seasons ?? 0) >= 4 && p.rank <= PLAYS
			? say(
					`${last(p)} gave us ${count(p.seasons!)} seasons, and we're grateful for that.`,
					`We want to thank ${last(p)} for ${his} ${count(p.seasons!)} seasons here.`,
					`${last(p)} spent ${count(p.seasons!)} seasons here, and ${he} has our respect and our thanks.`,
				)
			: undefined;

	// Its record, if it says something about now.
	const winp = record ? record.won / (record.won + record.lost) : 0.5;
	const wl = record ? `${record.won}-${record.lost}` : "";
	const current = !!record && record.season === season && !offseason;
	const past = !!record && !current;

	if (reasons.why && out) {
		if (reasons.why === "room") {
			add(
				say(
					`This was about flexibility. Moving ${out.name}'s contract gives us the cap room to be active in free agency.`,
					`We wanted cap room for free agency, and moving ${out.name}'s contract gets us there.`,
				),
			);
		} else {
			add(`We had more players than roster spots, so somebody had to go.`);
			add(
				`${out.name} is owed ${owed(out)}, and finding ${him} a new team was better for everyone than releasing ${him}.`,
			);
		}
		if (gave.picks.length > 0) {
			add(
				`It took ${picksText(gave.picks)} to get it done, and we thought that was reasonable.`,
			);
		}
		add(thanks(out));
		return spoken();
	}

	// Only picks both ways: up or down in a draft, or one draft for another.
	if (!out && !inn) {
		const top = (a: Assets) =>
			Math.min(...a.picks.map((dp) => numberOf(dp) ?? Infinity));
		const up = top(got);
		const down = top(gave);
		if (up < down) {
			return `We liked what was there at No. ${up} and didn't want to leave it to chance. It cost us ${picksText(gave.picks)} to move up, and we were comfortable with that.`;
		}
		if (down < up) {
			return `We thought we could move off No. ${down} and still come out ahead. ${upper(picksText(got.picks))} gives us more ways to add talent.`;
		}
		return `We felt ${picksText(got.picks)} fit our timeline better than what we gave up.`;
	}

	// THE TEAM THAT GOT THE BEST PLAYER IN IT.
	if (
		inn &&
		(inn.rank <= PLAYS || prospect(inn)) &&
		(!out || inn.leagueRank < out.leagueRank) &&
		(inn.leagueRank <= GOOD || near > HARDLY || prospect(inn))
	) {
		const now = near > 0 && near >= 0.5 * later;
		const contending = (after[0] ?? 0) >= CONTENDER;
		const soon = after.findIndex((p, y) => y >= 1 && y <= 3 && p >= CONTENDER);
		if (contending && !now && later > 0) {
			add(
				say(
					`We already like our chances ${soonest}. This was about staying in that position for years to come.`,
					`This was less about ${soonest} than about the next few years. We want to keep competing for championships.`,
				),
			);
		} else if (contending && current && winp >= 0.6) {
			add(
				say(
					`At ${wl}, we think we have a team that can win a championship, and it's our job to give it every chance.`,
					`We're ${wl}, and we believe we can win a championship this season.`,
					`We like where we are at ${wl}. We also know how hard it is to win a championship, and we saw a way to get better.`,
				),
			);
		} else if (contending) {
			add(
				say(
					past &&
						winp >= 0.6 &&
						`We won ${record!.won} games last season, and we think we can win a championship ${soonest}.`,
					`We think we can win a championship ${soonest}, and we wanted to give this group every chance.`,
					`Our goal ${soonest} is a championship, and we believe we're close enough to push for it.`,
				),
			);
		} else if (soon >= 1) {
			const year = reasons.from + soon;
			add(
				say(
					`We think we can be competing for championships by ${year}, and this helps us get there.`,
					`We see ${year} as a season when this team can really contend, and we're building toward it.`,
				),
			);
		} else if (now && current && winp < 0.5) {
			add(
				say(
					`We're not satisfied with ${wl}, and this makes us better right away.`,
					`One trade doesn't fix ${wl}, but we have a responsibility to get better.`,
				),
			);
		} else if (now) {
			add(
				say(
					`We're not claiming this makes us a championship team, but it makes us better.`,
					`We've got work to do to catch the best teams in the league, and this is a step.`,
				),
			);
		}

		if (!now && !contending && soon < 1 && inn.age <= 25) {
			add(
				say(
					`We're not where we want to be yet, and we're looking for players we can build with.`,
					`We're trying to put together a group that can grow together.`,
				),
			);
		}

		const beside =
			best && best.pid !== inn.pid && !gives.some((p) => p.pid === best.pid)
				? best.name
				: undefined;
		const rising = inn.age <= 25 && inn.growth >= 2;
		if (inn.leagueRank <= STAR) {
			add(
				say(
					`You don't get many chances to add a player as good as ${inn.name}.`,
					`${inn.name} is one of the best players in this league.`,
					!!beside &&
						`${inn.name} is one of the best players in this league, and now ${he} gets to play with ${beside}.`,
				),
			);
		} else if (rising && !now) {
			add(
				say(
					`${inn.name} is ${inn.age}, and we think ${his} best basketball is ahead of ${him}.`,
					`We see a lot of room for ${inn.name} to grow. ${He}'s only ${inn.age}.`,
				),
			);
		} else if (inn.rank <= STARTS) {
			add(
				say(
					`${inn.name} will have a big role for us.`,
					!!beside && `${inn.name} gives ${beside} more help.`,
					`${inn.name} makes our starting group stronger.`,
				),
			);
		} else {
			add(
				say(
					current &&
						contending &&
						`${inn.name} gives us more depth, and you need that in the playoffs.`,
					`${inn.name} gives us another player we can rely on off the bench.`,
					`We wanted a deeper rotation, and ${inn.name} helps with that.`,
				),
			);
		}
		if (rising && (inn.leagueRank <= STAR || now)) {
			add(
				say(
					`${He}'s also ${inn.age}, so we think ${he} still has better years ahead.`,
					`At ${inn.age}, ${he} can be part of this for a long time.`,
				),
			);
		}

		// The price, or whom it gave up.
		const price =
			firstsOut.length >= 2
				? say(
						`${upper(picksText(firstsOut))} is a significant price, and we thought hard about it. We believe this team is worth it.`,
						`We know what ${picksText(firstsOut)} are worth. We think ${last(inn)} is worth it.`,
						`Giving up ${picksText(firstsOut)} was not something we took lightly.`,
					)
				: out && out.rank <= PLAYS && out.leagueRank <= 2 * GOOD
					? say(
							(out.seasons ?? 0) >= 3 &&
								`It was hard to part with ${out.name}, who did a lot for us.`,
							`To get a good player you have to give one up, and ${out.name} is a good player.`,
						)
					: firstsOut.length === 1
						? say(
								`It cost us a first-round pick, and we thought that was fair.`,
								`We were willing to part with a first-round pick to get ${him}.`,
							)
						: undefined;
		if (inn.rank <= STARTS || !price) {
			const stay = inn.stay;
			if (yearsLeft(inn) >= 2) {
				add(
					say(
						`${He}'s under contract through ${inn.contract.exp}, which was important to us.`,
						`Having ${him} signed through ${inn.contract.exp} was part of the appeal.`,
					),
				);
			} else if (
				stay !== undefined &&
				stay >= SURE &&
				inn.rank <= STARTS &&
				!offseason
			) {
				add(
					say(
						`${His} contract is up after the season, and we expect to be able to keep ${him}.`,
						`${He} can be a free agent after the season, and we'd like ${him} to be here a lot longer than that.`,
					),
				);
			} else if (stay !== undefined && stay < 0.5 && now) {
				add(
					`We understand ${he} can leave after the season. We made this trade for what ${he} can do for us now.`,
				);
			}
		}
		add(price);
		return spoken();
	}

	// No real chance at a title this season or next.
	const noShot = Math.max(before[0] ?? 0, before[1] ?? 0) < SHOT;

	// A young player it got, still getting better.
	const kid = gets.find(
		(p) => p.age <= 24 && p.growth >= 3 && p.leagueRank <= 2 * GOOD,
	);
	// Traded for a player who can help for a lot less money, not for picks.
	const cheaper =
		out &&
		inn &&
		!kid &&
		firstsIn.length === 0 &&
		inn.rank <= PLAYS &&
		inn.use > 0 &&
		yearsLeft(out) >= 1 &&
		inn.contract.amount < 0.6 * out.contract.amount &&
		out.contract.amount - inn.contract.amount >= 8000;

	// What came back, for a team that gave up the best player in it.
	const back = () => {
		const helps =
			inn && inn !== kid && inn.rank <= PLAYS && inn.use > 0 ? inn : undefined;
		const kidText =
			kid &&
			say(
				`${kid.name} is ${kid.age}, and we think ${he} has a lot of growth ahead.`,
				`We like ${kid.name}. ${He}'s ${kid.age} and still getting better.`,
				`${kid.name} is a ${kid.age}-year-old we're excited to develop.`,
			);
		if (firstsIn.length >= 2) {
			const seasons = firstsIn
				.map((dp) => dp.season)
				.filter((s) => typeof s === "number");
			const range =
				seasons.length === firstsIn.length &&
				Math.max(...seasons) > Math.min(...seasons)
					? ` ${seasons.length === 2 ? "in" : "between"} ${Math.min(...seasons)} and ${Math.max(...seasons)}`
					: "";
			const picks = `${picksText(firstsIn)}${range}`;
			add(
				say(
					`Getting ${picks} gives us a real chance to build a better team.`,
					`We got ${picks}. We can draft with them, or use them to go get a player when the time is right.`,
					`${upper(picks)} will help us add the young talent we need.`,
				),
			);
			add(kidText);
		} else {
			add(kidText);
			if (firstsIn.length === 1) {
				const which = numberOf(firstsIn[0]!)
					? picksText(firstsIn)
					: `the first-round pick`;
				add(
					kid
						? `${upper(which)} was important to us as well.`
						: !noShot
							? `${upper(which.replace("the first", "a first"))} is something we can use down the road, in the draft or in a trade.`
							: say(
									`Adding ${which.replace("the first", "a first")} gives us another chance to find a young player to build with.`,
									`${upper(which)} was the key for us. That's how we plan to add young talent.`,
								),
				);
			}
		}
		if (helps && !cheaper && (!kid || firstsIn.length === 0)) {
			add(
				say(
					`${helps.name} will step into our rotation${yearsLeft(helps) >= 2 ? ` and is signed through ${helps.contract.exp}` : ""}.`,
					kid || firstsIn.length > 0
						? `We also get ${helps.name}, who can help us right away.`
						: `${helps.name} can help us right away.`,
				),
			);
		}
		if (firstsIn.length === 0 && got.picks.length > 0) {
			add(`We were able to add ${picksText(got.picks)} as well.`);
		}
	};

	// THE TEAM THAT GAVE UP THE BEST PLAYER IN IT.
	if (
		out &&
		(out.rank <= PLAYS || prospect(out)) &&
		out.leagueRank <= 2 * GOOD
	) {
		// The season it is building toward.
		const y = after.findIndex((p, i) => i >= 2 && p >= CONTENDER);
		const burden =
			out.use < 0 && yearsLeft(out) >= 1 && out.contract.amount >= 5000;
		const leaving = out.stay !== undefined && out.stay < UNSURE;
		// Better without him, or as good, this season.
		const better = near > HARDLY;

		if (burden) {
			add(
				say(
					`This was largely about flexibility. ${out.name} is owed ${owed(out)}, and that limited what else we could do.`,
					`${out.name} is owed ${owed(out)}, and we felt that money could do more for this team elsewhere.`,
				),
			);
		} else {
			if (better) {
				add(
					say(
						`We think this makes us a better team.`,
						`We did this because we think it makes us better.`,
					),
				);
			} else if (noShot && y >= 2) {
				add(
					say(
						`We think our best chance to win is a few years away, closer to ${reasons.from + y}, and we're making decisions with that in mind.`,
						`We're building toward ${reasons.from + y}, not ${soonest}, and every move has to fit that.`,
					),
				);
			} else if (noShot && current && winp < 0.42) {
				add(
					say(
						`At ${wl}, we have to be realistic about where we are.`,
						`We're ${wl}, and that has to shape how we look at the next few years.`,
						`Nobody here is satisfied with ${wl}, and we don't believe there's a quick fix.`,
					),
				);
			} else if (noShot && current && winp >= 0.55) {
				add(
					say(
						`We're ${wl} and proud of it, but we didn't believe this group was going to win a championship.`,
						`Our players have earned that ${wl} record, and this isn't a knock on them. When we compared ourselves to the very best teams, we still saw a gap.`,
					),
				);
			} else if (noShot && current) {
				add(
					say(
						winp >= 0.48 &&
							`At ${wl}, we're a competitive team, but being competitive isn't the goal.`,
						winp < 0.5 &&
							`We're ${wl}, and we think we'd be kidding ourselves to say we're one move away.`,
						`We're ${wl}, and we didn't see a path from there to a championship with this group.`,
						winp >= 0.5 &&
							`We give our players credit for being ${wl}. We also have to be honest about how far we are from the best teams.`,
					),
				);
			} else if (noShot && past && winp < 0.42) {
				add(
					say(
						`We won ${record!.won} games last season, and we have to be realistic about how far away we are.`,
						`After going ${wl} last season, we weren't going to fix everything at once.`,
					),
				);
			} else if (noShot && past) {
				add(
					say(
						winp >= 0.55
							? `We won ${record!.won} games last season, and we're proud of that. We still didn't see this group winning a championship.`
							: `We went ${wl} last season, and we didn't think running it back would make us a championship team.`,
						`We took an honest look at this roster, and we didn't see it winning a championship ${soonest}.`,
						winp < 0.55 &&
							`We won ${record!.won} games last season. That's still a long way from where the best teams are.`,
					),
				);
			} else if (noShot) {
				add(
					say(
						`We took an honest look at this roster, and we didn't see it winning a championship ${soonest}.`,
						`We didn't believe this group, as it was, was going to win a championship.`,
					),
				);
			}

			if (cheaper && !leaving) {
				add(
					`${out.name} is a good player, but ${he}'s owed ${owed(out)}. ${inn.name} can help us for a lot less, and that gives us more room to keep improving.`,
				);
			} else if (leaving) {
				add(
					say(
						`${out.name}'s contract is up after the season, and we weren't confident we could keep ${him}.`,
						`${out.name} can be a free agent after the season, and we couldn't risk losing ${him} for nothing.`,
					),
				);
			} else if (better) {
				add(
					gets.filter((p) => p.use > 0).length >= 2
						? `${out.name} is a good player, but we were able to fill more than one need.`
						: `It's hard to give up a player like ${out.name}, but this puts us in a better position.`,
				);
			} else if (!noShot) {
				add(
					Math.abs(change(0)) < HARDLY
						? say(
								`This came down to value. ${out.name} is a good player, but we don't think this changes what we can do ${soonest}.`,
								`We like our team ${soonest}, and we still do without ${out.name}. The return was too good to pass up.`,
							)
						: `${out.name} is a good player, and we understand what we're giving up ${soonest}. We thought the return was worth it.`,
				);
			} else if (out.age >= 29) {
				add(
					say(
						`${out.name} is ${out.age} and can help a team that's trying to win now. We're on a different timeline.`,
						`${out.name} still has a lot to give, but ${he}'s ${out.age}, and we're looking further ahead than that.`,
					),
				);
			} else if (out.age >= 25 && out.growth < 1) {
				add(
					out.leagueRank <= GOOD
						? say(
								`${out.name} is ${out.age} and in ${his} prime, and we didn't expect to be ready to win while that's still true.`,
								`${out.name} is ${out.age}. By the time we're ready to compete for a championship, ${his} best years might be behind ${him}.`,
								out.age >= 27 &&
									(firstsIn.length > 0 || (!!inn && inn.age <= out.age - 3)) &&
									`${out.name} is a very good player at ${out.age}, but we needed to get younger.`,
							)
						: say(
								`${out.name} has been a good player for us, but we need to be thinking longer term.`,
								`We think highly of ${out.name}, but at ${out.age} ${he} didn't line up with where we're headed.`,
							),
				);
			} else {
				add(
					say(
						`${out.name} is ${out.age} and has a bright future, so this wasn't an easy decision. The return made it the right one.`,
						`It's never easy to trade a ${out.age}-year-old like ${out.name}. In the end, what we got back does more for us.`,
					),
				);
			}
		}
		back();
		add(thanks(out));
		return spoken();
	}

	// A small move.
	if (out && out.rank > PLAYS && out.use >= 0 && gives.length === 1) {
		add(
			say(
				`There weren't many minutes here for ${out.name}, and this gives ${him} a fresh start.`,
				`${out.name} wasn't going to play much for us, so this made sense for both sides.`,
			),
		);
	} else if (inn && inn.use > 0) {
		add(
			say(
				`This is a small move, but we think it helps us.`,
				`We're always looking for ways to improve the roster, even at the margins.`,
			),
		);
	}
	if (
		inn &&
		out &&
		inn.rank > PLAYS &&
		out.rank > PLAYS &&
		sentences.length < 1
	) {
		add(
			`We think ${inn.name} fits us a little better at the end of the bench.`,
		);
	} else if (inn && inn.use > 0 && inn.rank <= ROSTERED) {
		add(
			inn.growth >= 3 && inn.age <= 24
				? `${inn.name} is ${inn.age}, and we'd like to see what ${he} can become here.`
				: yearsLeft(inn) >= 2 && inn.contract.amount < 5000
					? `${inn.name} gives us depth, and ${he}'s signed through ${inn.contract.exp}.`
					: `${inn.name} gives us some depth.`,
		);
	}
	if (got.picks.length > 0) {
		add(`We also add ${picksText(got.picks)}.`);
	}
	if (sentences.length === 0) {
		add(
			out && out.use < 0 && yearsLeft(out) >= 1 && out.contract.amount >= 5000
				? `${out.name} is owed ${owed(out)}, and moving that contract gives us more flexibility.`
				: inn
					? `This is a small move. We think ${inn.name} is a better fit for our bench.`
					: `This is a small move that gives us a little more flexibility with the roster.`,
		);
	}
	return spoken();
};
