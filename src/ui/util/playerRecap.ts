import type {
	RecapCareerHigh,
	RecapDraftInfo,
	RecapPlayer,
	RecapPlayerBatch,
	RecapCollege,
	RecapRetirement,
	RecapTeamPlayer,
} from "../../worker/util/getPlayerRecapData.ts";
import { stripOuterCodeFence } from "./stripOuterCodeFence.ts";
import { FICTIONAL_LEAGUE_NOTICE } from "./fictionalLeagueNotice.ts";
import { AMERICAN_ENGLISH_NOTICE } from "../../common/americanEnglish.ts";

// The league-wide PLAYER season recap: one short piece of writing per player
// per season, filed into that player's own note under a [year] heading.
//
// The goal is to humanize the league - after a few seasons a player's note
// reads as a career with a shape to it, not a stat line. That only works if the
// AI can see the whole arc, so every player carries their full history into the
// prompt: stats and complete ratings for every season, transactions, awards,
// feats and injuries.
//
// Data is packed DENSELY (short labelled rows, not prose) because a batch is
// dozens of full careers and every wasted token is reply room taken away from
// the last players in the batch.

const INSTRUCTIONS = `You are the beat writer who covered this fictional league all season, filing your end-of-season piece on EACH player below - the kind a reader finds in the paper the week the season ends. Write a piece on the LISTED SEASON for every one of them.

${FICTIONAL_LEAGUE_NOTICE}

${AMERICAN_ENGLISH_NOTICE}

WRITE IT LIKE A REPORTER, NOT A DATABASE. You watched these players all year; the data below is your notebook, not your copy. A real beat writer's piece has an angle and a voice:
- A lede that earns the read. Open on the thing that defined his year: a turning point, a contrast, a moment, a role that changed under him, a sharp line about what kind of player he became. Never open with his name followed by his averages, never with where he was drafted, and never with a sentence that could sit on top of anyone's season.
- Specifics over summaries. The night he went for 38, the month he lost to the ankle, the trade that put him in a new jersey, the teammate he was playing behind or carrying, where his team finished - concrete details from the data are what make a piece read like someone was there.
- A point of view. Say what the season meant: whether he arrived, stalled, held on, or slipped; whether his team got what it needed from him. Back it with the facts in front of you, but commit to it.
- Numbers used the way a writer uses them. Two or three that matter, worked into sentences and rounded the way people talk ("nearly 20 a night", "just under 40 percent from three") - not a run of averages, never a stat line read back in a row.
- An ending that lands. Close on what comes next, what it set up, or what it cost him - never on a stat total or a summary of what you already said.
- Every piece in this batch is its own. Do not open two pieces the same way or fall into one template for everyone; reread the batch as an editor would before you finish.

Length: judge it by how much there is to say. A deep-bench player who barely played might get one or two sentences - still written, not recited. A star, or anyone with a real story that year (a breakout, a collapse, an injury, a trade, an award, a title run, a contract year, a rookie debut, a last season), can get two or three short paragraphs. Most players land in between. Never pad a nothing season.

Each player's data is their career UP TO AND INCLUDING this season: stats by season, full ratings by season (so you can see skills develop or erode), transactions, awards, statistical feats, and injuries. Anything he missed time with THIS season is listed separately as INJURIES THIS SEASON with the games lost - if it's there, it is part of the story, and a year cut short by injury should never read as a quiet decline. Use that history to give the season meaning - a 19 ppg year reads differently as a breakout, a career year, or the start of a decline. Write as if the season has just ended and nobody knows what happens next. A COLLEGE line is where he played in school before the league: background only, and those schools are not teams in this league.

The LEAGUE block above the players carries this season's standings, each team's rotation (so you know who a player's teammates were and where he sat in the pecking order), the league leaders and league-average per game in every major category (so you can say where a season actually ranked instead of guessing), and the award races in finishing order. Use them. "Second in the league in rebounding", "the only other man on the roster averaging double figures", "finished fourth in MVP voting" are the sentences that make a recap worth reading, and they are all checkable from that block - so never invent one. A player's own block also lists his AWARD FINISH where he placed in a race, SEASON BESTS, his best single game in each category that year, and STORYLINES: the change from last season, career highs, where he ranked on his own team and in the league, a new team, a contract year. They are worked out for you and they are facts; build the piece around the ones that matter for him.

Every stat line carries the team's record and how that team's year ended, and the league standings for this season are listed above the players. Use that context where it makes the piece better: 24 ppg on a 19-63 team is a different story from 24 ppg on a title winner, and a role player's year is often best told through what his team was chasing. Keep the focus on the PLAYER - team context is there to give his season stakes, not to become a team recap.

EVERY TRANSACTION IS DATED THE SAME WAY, so you always know exactly when a player changed teams. A move marked "(for YYYY)" was made in the offseason and takes effect that year: "2002 free agency (for 2003): signed with LAL" is a player who spent the whole of 2002 elsewhere and pulls on a Los Angeles jersey for the first time in 2003. Everything else - a trade in the regular season, a signing at the deadline - happened inside the season it is dated to, and his stat lines will show both teams that year. That is how a player got to the team he is playing for, and it is one of the most useful things you have.

Ratings are scouting information for YOU, not material for the page. Never print a rating number and never refer to one - no "a 78 three-point rating", no "his overall climbed to 71", no "peaked at 84", no grades or tiers derived from them. Read them to know what a player is good at, what he cannot do, and how that changed year to year, then say it the way a writer would: an elite finisher, no handle to speak of, a jumper that finally came around, legs that went at 33. The same goes for any teammate's or draft pick's ratings.

COUNTS ARE GIVEN, NEVER WORKED OUT. "His third All-Star nod", "a fifth straight season over 20 a night", "the most points since his rookie year": every count, run and "first since" must be one the data states (AWARDS lists each with how many times; STORYLINES and career highs carry the rest). If the one you want isn't there, say it without the number. And never shrink a career: when you sum up a stretch of it, take the whole of what the data shows, not a shorter window that leaves an award or a big season out.

Write like someone who watched these seasons happen. Everything in front of you is settled fact - what he averaged, when he was hurt, the night he went for 51, which team he was on and how he got there - so state it plainly and with confidence. Never hedge about it: no "appears to have", no "presumably", no "it seems he was traded at some point". If something genuinely isn't in the data, leave it out. Do not invent anything to fill the color in: no quotes from anyone (nobody's words are on the record here), no locker-room scenes, no opponents, dates or game situations the data doesn't give you. The voice is yours; the facts are only what is listed.

These are rendered as Markdown, so use it where it earns its place: **bold** a player's name the first time it appears and bold the numbers a reader should take away from the piece, *italics* for the occasional bit of emphasis. Name teams in full the way a writer would - "the Toronto Raptors", "Toronto" - using the region and nickname given in the LEAGUE block, never the abbreviation, because names get turned into links to that season's team page and "TOR" does not. Keep it light: a paragraph with everything bolded reads worse than one with nothing bolded.

RETIRING PLAYERS GET TWO PIECES. A player marked RETIRING AFTER THIS SEASON has just played his last season, and his block carries his career totals and career-best games. Write his season piece exactly like everyone else's, and then a SECOND, separate piece: the retirement story the paper runs when he hangs it up - written by the writer who covered him, about the player people actually watched, not a career summary.
- Find the career's story before you write a word. What was he? The franchise's steady hand through lean years, the shooter every contender wanted in the spring, the star whose peak was too short, the journeyman who kept getting another call, the role player who was there for a title. Lead with that, not with his draft position or his first season.
- Do not walk the career year by year. Pick the seasons and moments that define it - the peak, the title run, the trade, the injury that changed it, the late-career role - and tell those, in whatever order serves the story.
- Use the career-best games and the key seasons for color; use career averages sparingly, and never end on totals ("he played 107 playoff games in all" is not an ending). End on how he will be remembered, or on the one thing that sums him up - in your own words, not a cliche ("end of an era", "he will be missed", "a career to be proud of").
- Scale it to the career, and do not give everyone the same treatment: Hall of Famers and decorated stars get a full feature, several paragraphs; solid long-tenured players a couple of tight paragraphs; role players and journeymen a short paragraph; players who barely played, and especially undrafted players who never logged a game, one or two honest sentences. Do not invent a career that isn't there.

THE RETIREMENT HEADLINE is a newspaper headline, written for THIS man. It has to say something true only of him: his team, his role, his signature skill, his moment, the shape of his career - the way "The steady hand through New Jersey's lean years", "The shooter every contender wanted in the spring" or "A title in Boston, a home in New Jersey" each could only be about one man. Never build it from a count of years, seasons, games, teams or rings ("Fourteen years and one ring", "Sixteen years, one team", "941 games later"), never a generic line that could top anyone's retirement ("The quiet exit", "A long career ends", "Farewell to a veteran"), and never the same pattern twice in one batch.

Follow these rules EXACTLY:
- Put your ENTIRE reply inside ONE fenced code block: open with a line of exactly \`\`\`markdown, then all the recaps, then a final line of exactly \`\`\`. Nothing before or after the fence - no preamble, no summary.
- The FIRST line inside the fence must be the season stamp given below, copied exactly. It is how the reply is checked against the season it was written for; without it nothing can be filed.
- Begin every player's recap with a line containing ONLY this marker: <!--player:ID--> (replace ID with that player's number, shown as "PLAYER <ID>" below). This is how each recap is filed to the correct player - never omit it, never change it.
- Straight after a <!--player:ID--> marker, write the season piece as plain prose. NO headline, NO title, NO heading line, no bold lead-in, no year - start with the first sentence of the piece itself. No stat table, no bullet lists.
- For a RETIRING player only, add the retirement story after his season piece under a DIFFERENT marker line: <!--retired:ID--> (same ID). This one DOES get a headline: the line straight after the marker is the headline described above - under ten words, no ending period, no bold, no brackets and no year. Then a blank line, then the story.
- Never state a rating number. Statistics (points, rebounds, percentages, records, league ranks, award finishes) are fine to quote; ratings are not.
- Include EVERY player listed, in the order given. Do not skip anyone, and do not merge players.
- Put exactly one blank line between pieces.`;

const one = (x: number) => (Math.round(x * 10) / 10).toFixed(1);

const ordinal = (n: number) => {
	const rem100 = n % 100;
	if (rem100 >= 11 && rem100 <= 13) {
		return `${n}th`;
	}
	return `${n}${["th", "st", "nd", "rd"][n % 10] ?? "th"}`;
};

const pct = (made: number, attempted: number) =>
	attempted > 0 ? `${Math.round((made / attempted) * 1000) / 10}%` : "-";

// Height in inches to the way anyone would write it.
const height = (inches: number) =>
	inches > 0 ? `${Math.floor(inches / 12)}'${inches % 12}"` : undefined;

// A season's stat line, per game, in a fixed compact order.
const statLine = (s: RecapPlayer["stats"][number]) => {
	const perGame = (v: number) => (s.gp > 0 ? one(v / s.gp) : "0.0");
	return [
		`${s.season}${s.playoffs ? "p" : ""}`,
		s.abbrev,
		`age${s.age}`,
		// Games started alongside games played, because moving into (or out of) a
		// starting lineup is one of the most common shapes a season has.
		s.gs === undefined ? `${s.gp}g` : `${s.gp}g/${s.gs}gs`,
		`${perGame(s.min)}m`,
		`${perGame(s.pts)}p`,
		`${perGame(s.trb)}r`,
		`${perGame(s.ast)}a`,
		`${perGame(s.stl)}s`,
		`${perGame(s.blk)}b`,
		`${perGame(s.tov)}to`,
		`fg${pct(s.fg, s.fga)}`,
		`3p${pct(s.tp, s.tpa)}`,
		`ft${pct(s.ft, s.fta)}`,
		s.per !== undefined ? `per${one(s.per)}` : undefined,
		// What the team did that year, so the career reads with stakes attached.
		s.teamResult ? `[${s.teamResult}]` : undefined,
	]
		.filter(Boolean)
		.join(" ");
};

const ratingLine = (r: RecapPlayer["ratings"][number]) => {
	const subs = Object.entries(r.ratings)
		.map(([key, value]) => `${key}${value}`)
		.join(" ");
	return `${r.season} age${r.age} ${r.pos} ovr${r.ovr} pot${r.pot}${
		subs ? ` | ${subs}` : ""
	}`;
};

// Where a rookie landed and what he walked into. Only present for the season's
// own draft class, so it costs nothing for everyone else.
const draftBlock = (d: RecapDraftInfo, season: number): string[] => {
	const lines: string[] = [];
	lines.push(
		`DRAFTED: rd${d.round} pk${d.pick}${
			d.overall !== undefined ? ` (#${d.overall} overall)` : ""
		} by ${d.abbrev}${d.teamResult ? ` — ${d.abbrev} were ${d.teamResult}` : ""}`,
		`  Not yet played: the ${season} draft is held after the ${season} season ends, so his first season is ${season + 1}.`,
	);
	if (d.roster.length > 0) {
		lines.push(`  Roster joining (best first):`);
		for (const spot of d.roster) {
			lines.push(
				`    ${spot.name} ${spot.pos} age${spot.age} ovr${spot.ovr} pot${spot.pot}`,
			);
		}
	}
	return lines;
};

// His college career (the college level's), in full: the draft class's
// pieces are built on it. Every college season with his school's record and
// how its year went, then the whole career's totals, bests, awards, transfers
// and how he left.
const collegeBlock = (c: RecapCollege): string[] => {
	const lines = [
		"COLLEGE (his college career before the league. These are SCHOOLS at the college level, never teams in this league):",
	];
	const recruit = [
		c.stars !== undefined ? `${c.stars}-star recruit` : undefined,
		c.rank !== undefined ? `#${c.rank} in his class` : undefined,
		c.recruited ? "signed out of high school" : undefined,
		c.offers && c.offers.length > 0
			? `offers from ${c.offers.join(", ")}`
			: undefined,
		c.visits && c.visits.length > 0
			? `visited ${c.visits.join(", ")}`
			: undefined,
	].filter(Boolean);
	if (recruit.length > 0) {
		lines.push(`  Recruiting: ${recruit.join(", ")}`);
	}
	for (const s of c.seasons) {
		const school = `${s.school}${s.conf ? ` (${s.conf})` : ""}`;
		const team = [s.record, ...s.finish].filter(Boolean).join("; ");
		lines.push(
			`  ${s.season} ${s.classYear} age${s.age} ${school}${team ? ` [${team}]` : ""}${
				s.nil !== undefined ? ` NIL $${money(s.nil)}` : ""
			}`,
		);
		if (s.stats) {
			lines.push(`    season: ${statLine(s.stats)}`);
		}
		if (s.postseason) {
			lines.push(`    postseason: ${statLine(s.postseason)}`);
		}
	}
	const total = careerTotals(c.career);
	if (total) {
		lines.push(`  College career per game: ${total}`);
	}
	const post = careerTotals(c.postseason);
	if (post) {
		lines.push(`  College postseason per game: ${post}`);
	}
	const bests = careerHighsLine("College bests", c.careerHighs);
	if (bests) {
		lines.push(bests);
	}
	if (c.awards.length > 0) {
		lines.push(
			`  College awards (each with how many times): ${awardCounts(c.awards)}`,
		);
	}
	if (c.transfers.length > 0) {
		lines.push(`  Transfers: ${c.transfers.join("; ")}`);
	}
	if (c.feats.length > 0) {
		lines.push(
			`  College feats: ${c.feats.map((f) => `${f.season} ${f.text}`).join("; ")}`,
		);
	}
	if (c.left) {
		lines.push(`  ${c.left[0]!.toUpperCase()}${c.left.slice(1)}`);
	}
	return lines;
};

// The same for a season recap, where college is background: one line.
const collegeLine = (c: RecapCollege): string => {
	const spans: { school: string; from: number; to: number }[] = [];
	for (const s of c.seasons) {
		const last = spans.at(-1);
		if (last && last.school === s.school) {
			last.to = s.season;
		} else {
			spans.push({ school: s.school, from: s.season, to: s.season });
		}
	}
	const parts = [
		spans
			.map(
				(x) => `${x.school} ${x.from === x.to ? x.from : `${x.from}-${x.to}`}`,
			)
			.join(", then "),
		careerTotals(c.career),
		c.stars !== undefined ? `${c.stars}-star recruit` : undefined,
		c.awards.length > 0 ? `awards: ${awardCounts(c.awards)}` : undefined,
	].filter(Boolean);
	return `COLLEGE (before the league; schools, not teams in this league): ${parts.join("; ")}`;
};

// NIL in thousands, as people say it.
const money = (thousands: number) =>
	thousands >= 1000
		? `${(Math.round(thousands / 100) / 10).toFixed(1)}M`
		: `${Math.round(thousands)}K`;

const HIGH_LABELS: Record<string, string> = {
	pts: "points",
	trb: "rebounds",
	ast: "assists",
	stl: "steals",
	blk: "blocks",
	tp: "threes",
};

// A career's best games, told as nights: bests that came in the same game on
// one line ("31 points and 12 assists in one game, 2014 NJ"), the rest alone,
// so a writer can say which night it was without inventing a triple-double.
const careerHighsLine = (
	label: string,
	highs: Record<string, RecapCareerHigh> | undefined,
): string | undefined => {
	if (!highs) {
		return undefined;
	}
	const byGame = new Map<string, { at: string; parts: string[] }>();
	for (const [stat, high] of Object.entries(highs)) {
		const key = high.gid === undefined ? `alone:${stat}` : `game:${high.gid}`;
		const entry = byGame.get(key) ?? {
			at: `${high.season} ${high.abbrev}`,
			parts: [],
		};
		entry.parts.push(`${high.value} ${HIGH_LABELS[stat] ?? stat}`);
		byGame.set(key, entry);
	}
	const nights = [...byGame.values()].map(({ at, parts }) =>
		parts.length > 1
			? `${parts.join(" and ")} in one game (${at})`
			: `${parts[0]!} (${at})`,
	);
	return nights.length > 0
		? `  ${label} (his best single game in each; separate games except where one says "in one game"): ${nights.join("; ")}`
		: undefined;
};

// The career totals a retrospective leans on. Summed in the worker, because an
// AI asked to add up eighteen season rows itself gets them wrong.
const careerTotals = (line: Record<string, number> | undefined) =>
	line
		? `${one(line.pts ?? 0)}p ${one(line.trb ?? 0)}r ${one(line.ast ?? 0)}a ${one(line.stl ?? 0)}s ${one(line.blk ?? 0)}b ${one(line.min ?? 0)}m fg${line.fgp ?? 0}% 3p${line.tpp ?? 0}% ft${line.ftp ?? 0}% over ${line.gp ?? 0}g`
		: undefined;

// Counted for it, each award with how many times and when: left to count a
// list, the AI got "his fourth" wrong.
const awardCounts = (awards: { season: number; type: string }[]) => {
	const byType = new Map<string, number[]>();
	for (const a of awards) {
		byType.set(a.type, [...(byType.get(a.type) ?? []), a.season]);
	}
	return [...byType]
		.map(
			([type, seasons]) =>
				`${type} x${seasons.length} (${[...seasons].sort((a, b) => a - b).join(", ")})`,
		)
		.join("; ");
};

const retirementBlock = (r: RecapRetirement): string[] => {
	const totals = careerTotals;

	const lines = [
		`RETIRING AFTER THIS SEASON — age ${r.ageAtRetirement}, ${r.seasonsPlayed} season${
			r.seasonsPlayed === 1 ? "" : "s"
		}${
			r.firstSeason !== undefined && r.lastSeason !== undefined
				? ` (${r.firstSeason}-${r.lastSeason})`
				: ""
		}, ${r.totalGP} career games, peak ovr ${r.peakOvr}${
			r.rings > 0 ? `, ${r.rings} championship${r.rings === 1 ? "" : "s"}` : ""
		}`,
	];

	const career = totals(r.career);
	if (career) {
		lines.push(`  Career per game: ${career}`);
	}
	const playoffs = totals(r.playoffs);
	if (playoffs) {
		lines.push(`  Playoffs per game: ${playoffs}`);
	}
	if (r.teams.length > 0) {
		lines.push(
			`  Teams: ${r.teams
				.map(
					(t) =>
						`${t.abbrev} (${t.from === t.to ? t.from : `${t.from}-${t.to}`}, ${t.gp}g)`,
				)
				.join(", ")}`,
		);
	}
	for (const line of [
		careerHighsLine("Career bests", r.careerHighs),
		careerHighsLine("Playoff bests", r.playoffHighs),
	]) {
		if (line) {
			lines.push(line);
		}
	}
	if (r.totalGP === 0) {
		lines.push("  Never played a game.");
	}

	return lines;
};

const playerBlock = (p: RecapPlayer, season: number): string => {
	const lines: string[] = [];
	lines.push(`PLAYER <${p.pid}>`);

	// A member of this season's own draft class hasn't played in the league,
	// so "no team" is wrong for him even when he has just been picked.
	const where =
		p.draft.year === season
			? `${season} draft class`
			: p.teamAbbrevs.length > 0
				? p.teamAbbrevs.join(" / ")
				: "no team";
	lines.push(`${p.name} — ${p.pos}, age ${p.age} in ${season}, ${where}`);

	const bio: string[] = [];
	const size = [height(p.hgt), p.weight > 0 ? `${p.weight} lbs` : undefined]
		.filter(Boolean)
		.join(", ");
	if (size) {
		bio.push(size);
	}
	if (p.born.loc) {
		bio.push(`from ${p.born.loc}`);
	}
	if (p.draft.year) {
		bio.push(
			p.draft.round > 0
				? `drafted ${p.draft.year} rd${p.draft.round} pk${p.draft.pick}${
						p.draft.abbrev ? ` by ${p.draft.abbrev}` : ""
					}`
				: `undrafted (${p.draft.year})`,
		);
	}
	if (p.retiredYear !== undefined) {
		bio.push(`retired ${p.retiredYear}`);
	}
	if (p.hof) {
		bio.push("Hall of Fame");
	}
	if (p.contract) {
		bio.push(
			`contract $${(p.contract.amount / 1000).toFixed(1)}M through ${p.contract.exp}`,
		);
	}
	if (p.injury) {
		bio.push(`injured: ${p.injury.type} (${p.injury.gamesRemaining}g)`);
	}
	if (bio.length > 0) {
		lines.push(bio.join("; "));
	}

	const reg = p.stats.filter((s) => !s.playoffs);
	const post = p.stats.filter((s) => s.playoffs);
	const thisSeason = reg.filter((s) => s.season === season);
	if (thisSeason.length > 0) {
		lines.push("THIS SEASON:");
		for (const s of thisSeason) {
			lines.push(`  ${statLine(s)}`);
		}
		for (const s of post.filter((x) => x.season === season)) {
			lines.push(`  ${statLine(s)}`);
		}
	} else if (p.draftInfo) {
		// He was drafted at the END of this season, so there is no season to have
		// missed. Saying "did not play" here invited the AI to write it up as
		// something that went wrong.
		lines.push(
			`THIS SEASON: not in the league yet — drafted at the end of ${season}, first season is ${season + 1}`,
		);
	} else if (p.draft.year === season) {
		// Same class, nobody called his name. He is still part of this draft's
		// story, and "did not play" would read as a season that went wrong.
		lines.push(
			`THIS SEASON: not in the league — went UNDRAFTED in the ${season} draft, held at the end of the ${season} season. No team has him.`,
		);
	} else {
		lines.push("THIS SEASON: did not play");
	}

	if (p.hooks && p.hooks.length > 0) {
		lines.push(`STORYLINES: ${p.hooks.join("; ")}`);
	}

	if (p.seasonHighs) {
		// "SEASON HIGHS (single game): 28pts 11trb 11ast" was read, reasonably, as
		// one 28-11-11 night — and written up as a triple-double that never
		// happened. Each of those is his best in that category across the whole
		// season, and they are usually three different nights.
		//
		// So group them by the game they actually came from: bests that share a
		// game are stated as one line (a real triple-double is then sayable), and
		// everything else stands alone as what it is.
		const byGame = new Map<string, string[]>();
		for (const [stat, high] of Object.entries(p.seasonHighs)) {
			// No gid (an old or imported league) means we can't prove two of these
			// shared a night, so they never get grouped.
			const key = high.gid === undefined ? `alone:${stat}` : `game:${high.gid}`;
			const list = byGame.get(key) ?? [];
			list.push(`${high.value} ${stat}`);
			byGame.set(key, list);
		}

		const parts = [...byGame.values()].map((group) =>
			group.length > 1 ? `${group.join(" and ")} in one game` : group[0]!,
		);
		if (parts.length > 0) {
			lines.push(
				`SEASON BESTS (one entry per category, each his best single game in THAT category; entries are from different games except where one says "in one game"): ${parts.join(
					"; ",
				)}`,
			);
		}
	}

	if (p.awardFinishes.length > 0) {
		lines.push(
			`AWARD FINISH: ${p.awardFinishes
				.map((a) => `${a.name} ${ordinal(a.rank)}`)
				.join("; ")}`,
		);
	}

	// Called out separately as well as in the career list below. For a
	// fifteen-year veteran the year being written is three entries buried in
	// thirty, and a season shaped by injuries is exactly the season most likely
	// to be recapped as a quiet decline instead.
	const injuriesThisSeason = p.injuries.filter((i) => i.season === season);
	if (injuriesThisSeason.length > 0) {
		const games = injuriesThisSeason.reduce((sum, i) => sum + i.games, 0);
		lines.push(
			`INJURIES THIS SEASON: ${injuriesThisSeason
				.map((i) => `${i.type} (${i.games}g)`)
				.join("; ")} — ${games} games missed`,
		);
	}

	if (reg.length > 0) {
		lines.push("CAREER (regular season):");
		for (const s of reg) {
			lines.push(`  ${statLine(s)}`);
		}
	}
	if (post.length > 0) {
		lines.push("CAREER (playoffs):");
		for (const s of post) {
			lines.push(`  ${statLine(s)}`);
		}
	}

	if (p.ratings.length > 0) {
		lines.push("RATINGS BY SEASON:");
		for (const r of p.ratings) {
			lines.push(`  ${ratingLine(r)}`);
		}
	}

	if (p.awards.length > 0) {
		lines.push(
			`AWARDS (each with how many times, through this season): ${awardCounts(p.awards)}`,
		);
	}
	if (p.transactions.length > 0) {
		lines.push("TRANSACTIONS:");
		for (const t of p.transactions) {
			lines.push(`  ${t}`);
		}
	}
	if (p.feats.length > 0) {
		lines.push(
			`FEATS: ${p.feats.map((f) => `${f.season} ${f.text}`).join("; ")}`,
		);
	}
	if (p.injuries.length > 0) {
		lines.push(
			`INJURY HISTORY: ${p.injuries
				.map((i) => `${i.season} ${i.type} (${i.games}g)`)
				.join("; ")}`,
		);
	}

	if (p.college) {
		// The draft class's pieces are built on it; anyone else's is background.
		if (p.draft.year === season) {
			lines.push(...collegeBlock(p.college));
		} else {
			lines.push(collegeLine(p.college));
		}
	}

	if (p.draftInfo) {
		lines.push(...draftBlock(p.draftInfo, season));
	}

	if (p.retiring) {
		lines.push(...retirementBlock(p.retiring));
	}

	return lines.join("\n");
};

// The league picture for the season being written. Sent ONCE for the whole
// batch rather than repeated per player, which is what makes it affordable.
const leagueBlock = (data: RecapPlayerBatch): string[] => {
	const teams = data.leagueTeams ?? [];
	if (teams.length === 0) {
		return [];
	}

	const lines = [`=== LEAGUE ${data.season} ===`];
	if (data.champion) {
		lines.push(`Champion: ${data.champion}`);
	}

	const byConf = new Map<string, typeof teams>();
	for (const team of teams) {
		const key = team.conf ?? "";
		byConf.set(key, [...(byConf.get(key) ?? []), team]);
	}

	for (const [conf, group] of byConf) {
		if (conf) {
			lines.push(conf);
		}
		for (const team of group) {
			// Full name alongside the abbreviation the stat lines use, so a recap can
			// name the team the way a writer would instead of inferring a city from
			// three letters.
			const label = [team.region, team.name].filter(Boolean).join(" ");
			lines.push(
				`  ${team.abbrev}${label ? ` = ${label}` : ""} ${team.won}-${team.lost}, ${team.result}`,
			);
			for (const spot of team.roster) {
				lines.push(`    ${rosterLine(spot)}`);
			}
		}
	}

	if (data.leaders.length > 0) {
		lines.push("", "LEAGUE LEADERS (per game, qualified players):");
		for (const row of data.leaders) {
			const board = row.players
				.map((p, i) => `${i + 1}. ${p.name} ${p.abbrev} ${one(p.value)}`)
				.join(", ");
			lines.push(`  ${row.label} (avg ${one(row.leagueAvg)}): ${board}`);
		}
	}

	if (data.awardRaces.length > 0) {
		lines.push("", "AWARD RACES (finishing order):");
		for (const race of data.awardRaces) {
			lines.push(
				`  ${race.name}: ${race.players
					.map((p, i) => `${i + 1}. ${p.name} ${p.abbrev}`)
					.join(", ")}`,
			);
		}
	}

	return lines;
};

// A teammate as the writer needs him: enough to see who the team leaned on.
const rosterLine = (p: RecapTeamPlayer) =>
	`${p.name} ${p.pos} age${p.age} ${p.gp}g ${one(p.min)}m ${one(p.pts)}p ${one(p.trb)}r ${one(p.ast)}a`;

// Stamped into the reply so a batch written for one season can't be filed into
// another. Every player carries the same pid whatever year it is, so nothing
// about a 2000 reply looks wrong when it lands in 2001 - the recaps just quietly
// attach to the wrong year on forty players' pages, and there is no way to tell
// afterward which ones came from where.
export const seasonStamp = (season: number) => `<!--season:${season}-->`;

const SEASON_STAMP_RE = /<!--\s*season:\s*(\d{4})\s*-->/;

export const parseRecapSeason = (rawText: string): number | undefined => {
	const match = SEASON_STAMP_RE.exec(stripOuterCodeFence(rawText));
	return match ? Number.parseInt(match[1]!) : undefined;
};

// This season's own draft class, written after the draft has been held. Also
// its own prompt rather than a corner of the season recap: every one of these
// players has zero stats and zero league history, so the recap prompt's whole
// apparatus - stat lines, league leaders, "how did his year go" - applies to
// none of them, and the two DRAFTED paragraphs it needed were an exception
// carved out for a group that was never going to fit.
//
// It KEEPS the league block: where a pick landed is the story, and naming the team properly and knowing what kind of
// season it just had are what make the piece worth reading.
const DRAFT_PICK_INSTRUCTIONS = `You are a basketball writer covering the draft for a fictional league. Write a piece on EACH member of the listed season's draft class below.

${FICTIONAL_LEAGUE_NOTICE}

${AMERICAN_ENGLISH_NOTICE}

THE DRAFT IS HELD AFTER THE SEASON ENDS. Every player below belongs to the LISTED SEASON's draft class, which means the draft has just taken place and his first season in the league is the one AFTER the listed season. He has never played a game in this league (college games are not this league's). He has not missed anything and nothing has gone wrong — never write that he "did not play this season", never treat the absence of stats as a fact about him, and never recap a season for him. Every piece is forward-looking.

COLLEGE. A player who came up through college carries a COLLEGE block: every school he played for (named in full, with its conference), each college season's line with his class year, his school's record that year and how its season ended (its final Top 25 rank, the conference tournament, its national tournament seed and how far it went, or the Invitational), his college postseason line, his college career numbers and best games, his college awards counted for you, any transfer, his recruiting stars, the NIL he was paid and how he left school. That is the career everyone watched before the draft, so build on it: what he did in school and for whom, the team he carried or the role he played, the March run or the early exit, the awards, whether he was a one-and-done or a four-year man, a transfer who found a home. Name schools in full as given, never by abbreviation. Those schools are NOT teams in this league; never mix them up with the LEAGUE block's teams. A player with no COLLEGE block did not come through college here: say nothing about a school for him.

DRAFTED PLAYERS. A player with a DRAFTED block was picked, and that block gives his round and pick, the drafting team, that team's just-finished season and the roster he is joining. Write where he went and what he is walking into: the role waiting for him, who he sits behind or alongside, whether the fit is natural or awkward, what the team appears to need, whether the pick was value where it came or a reach. Judge it from the roster given; never invent teammates. Then what he projects as — the player he could become, what has to improve, what may never come — reading his ratings alongside what his college seasons showed.

UNDRAFTED PLAYERS. A player marked UNDRAFTED went unpicked, and that is part of this draft's story too. Say honestly why nobody called his name and what, if anything, is worth a look — a skill that plays, a body that doesn't, an age problem. Keep these short: a paragraph, often less. Do not manufacture a prospect out of a player nobody wanted.

Length: scale it to the pick. A top selection can carry two or three paragraphs. A late first-rounder gets one solid one. Second-rounders and undrafted players get a paragraph or less. Never pad.

Ratings are scouting information for YOU, not material for the page. Never print a rating number and never refer to one — no "a 78 three-point rating", no "his overall is 71", no grades or tiers derived from them. Read them to know what he can and cannot do, then say it the way a writer would: an elite finisher, no handle to speak of, a jumper that needs rebuilding, feet that will struggle on the perimeter. The same goes for the ratings of anyone already on the roster he is joining.

The LEAGUE block above carries this season's standings and every team's rotation, so you know exactly what kind of team just spent a pick on him. Use it. Where you are uncertain, be uncertain about the PROJECTION — how good he gets, whether the fit works — not about the facts in front of you.

These are rendered as Markdown, so use it where it earns its place: **bold** his name the first time it appears, *italics* for the occasional bit of emphasis. Name teams in full the way a writer would — "the Toronto Raptors", "Toronto" — using the region and nickname given in the LEAGUE block, never the abbreviation, because names get turned into links to that season's team page and "TOR" does not. Keep it light.

Follow these rules EXACTLY:
- Put your ENTIRE reply inside ONE fenced code block: open with a line of exactly \`\`\`markdown, then all the pieces, then a final line of exactly \`\`\`. Nothing before or after the fence — no preamble, no summary.
- The FIRST line inside the fence must be the season stamp given below, copied exactly. It is how the reply is checked against the season it was written for; without it nothing can be filed.
- Begin every piece with a line containing ONLY this marker: <!--player:ID--> (replace ID with that player's number, shown as "PLAYER <ID>" below). This is how each piece is filed to the correct player — never omit it, never change it.
- Straight after the marker, write the piece as plain prose. NO headline, NO title, NO heading line, no bold lead-in, no year — start with the first sentence. No bullet lists, no ratings table.
- Include EVERY player listed, in the order given. Do not skip anyone, and do not merge players.
- Put exactly one blank line between pieces.`;

export const buildPlayerRecapPrompt = (data: RecapPlayerBatch): string => {
	// The draft-pick batch keeps the league block: the landing spot is the
	// entire point.
	const draftPicks = data.filter === "draftPicks";

	const instructions = draftPicks ? DRAFT_PICK_INSTRUCTIONS : INSTRUCTIONS;

	const scope = draftPicks
		? `This is batch ${data.batchIndex + 1} of ${data.batchCount} of the ${data.season} draft class (${data.players.length} players in this batch, ${data.totalPlayers} in the class).`
		: `This is batch ${data.batchIndex + 1} of ${data.batchCount} for this season (${data.players.length} players in this batch, ${data.totalPlayers} in the league).`;

	const header = [
		instructions,
		"",
		`SEASON STAMP (copy as the first line inside the fence): ${seasonStamp(data.season)}`,
		"",
		`LISTED SEASON: ${data.season}`,
		scope,
		"",
		...leagueBlock(data),
		"",
		draftPicks ? `=== ${data.season} DRAFT CLASS ===` : "=== PLAYERS ===",
	].join("\n");

	return [header, ...data.players.map((p) => playerBlock(p, data.season))].join(
		"\n\n",
	);
};

// Pull each piece out of the AI's reply. Everything from one marker up to the
// next is that piece's prose. There is no headline - the section is identified
// by its year alone, because an AI-written headline on top of every season is
// the most conspicuously machine-made thing in the note.
//
// The marker also says WHICH section of the note it belongs in - a season recap
// or a retirement writeup - so the two can never be filed as each other. They
// used to share one marker, and a reply pasted into the wrong button filed
// forty season recaps as retirement writeups with nothing to catch it.
export type ParsedPlayerRecap = {
	pid: number;
	kind: "season" | "retirement";
	// Only retirement writeups get one. A season recap is headed by its year
	// alone - an AI headline on every season is the most conspicuously
	// machine-made thing in a note - but a career retrospective is the one piece
	// that reads like an article and wants a title.
	headline: string;
	body: string;
};

// Strip the decoration an AI reaches for on a heading even when told not to,
// and drop any year it puts there - the year is supplied from the season being
// written, so a wrong one in the reply can never reach the note.
const cleanHeadline = (line: string) =>
	line
		.replace(/^#+\s*/, "")
		.replaceAll("**", "")
		.replace(/^\s*\[\s*\d{4}\s*]\s*/, "")
		.replace(/^\[|]$/g, "")
		.replace(/[.:]\s*$/, "")
		.trim();

// For SEASON recaps, told not to write a heading, an AI still sometimes writes
// one. Drop a leading line that is clearly a title - a bracketed year, a
// markdown heading, or a short bolded line - rather than letting it open the
// prose.
const HEADING_LINE = /^\s*(?:#{1,6}\s+|\[\s*\d{4}\s*]|\*\*[^*]{1,80}\*\*\s*$)/;

const stripHeadingLine = (chunk: string): string => {
	const lines = chunk.split("\n");
	const first = lines[0] ?? "";
	if (lines.length > 1 && HEADING_LINE.test(first)) {
		return lines.slice(1).join("\n").trim();
	}
	return chunk;
};

export const parsePlayerRecaps = (rawText: string): ParsedPlayerRecap[] => {
	const text = stripOuterCodeFence(rawText);
	const out: ParsedPlayerRecap[] = [];

	const re = /<!--\s*(player|retired):\s*(\d+)\s*-->/g;
	const markers: {
		pid: number;
		kind: "season" | "retirement";
		start: number;
		end: number;
	}[] = [];
	let match = re.exec(text);
	while (match !== null) {
		markers.push({
			pid: Number.parseInt(match[2]!),
			kind: match[1] === "retired" ? "retirement" : "season",
			start: match.index,
			end: match.index + match[0].length,
		});
		match = re.exec(text);
	}

	for (const [i, marker] of markers.entries()) {
		const bodyEnd = markers[i + 1]?.start ?? text.length;
		const chunk = text.slice(marker.end, bodyEnd).trim();
		if (chunk === "") {
			continue;
		}

		let headline = "";
		let body: string;
		if (marker.kind === "retirement") {
			const lines = chunk.split("\n");
			const first = cleanHeadline(lines[0] ?? "");
			const rest = lines.slice(1).join("\n").trim();
			// If it ignored the instruction and went straight into prose, keep the
			// whole thing rather than eating its first sentence.
			if (rest === "" || first.length > 80) {
				body = chunk;
			} else {
				headline = first;
				body = rest;
			}
		} else {
			body = stripHeadingLine(chunk);
		}
		if (body === "") {
			continue;
		}
		const parsed: ParsedPlayerRecap = {
			pid: marker.pid,
			kind: marker.kind,
			headline,
			body,
		};

		// A repeated marker is the AI restating itself; last one wins, matching
		// how re-running a season replaces rather than duplicates.
		const existing = out.findIndex(
			(x) => x.pid === parsed.pid && x.kind === parsed.kind,
		);
		if (existing >= 0) {
			out[existing] = parsed;
		} else {
			out.push(parsed);
		}
	}

	return out;
};
