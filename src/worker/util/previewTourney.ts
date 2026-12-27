import type { PreviewGame, PreviewSide } from "./gamePreviews.ts";
import { scoreOf, wordsOf, type Storyline } from "./previewWords.ts";
import { cap, numWord } from "./recapText.ts";

// A COLLEGE TOURNAMENT GAME'S STORYLINE IS WHAT'S AT STAKE IN IT: the title,
// the next round, or going home. (The two seasons' other storylines,
// previewStorylines.ts, go under it.)

// A round as a sentence says it: "the second round", "the semifinals", but
// "the Sweet 16", "the Final Four".
const roundWords = (round: string) =>
	/^(?:(?:first|second|third|opening) round|(?:national )?championship|(?:regional |national )?(?:quarter|semi)?finals?)$/i.test(
		round,
	)
		? round
				.toLowerCase()
				.replace(/championship$/, "championship game")
				.replace(/(quarter|semi)final$/, "$1finals")
		: round;

// The wins of their meetings before tonight.
const meetingsLine = ({
	meetings = [],
	home,
	away,
}: PreviewGame): Storyline | undefined => {
	const met = meetings.length;
	const lastOne = meetings.at(-1);
	if (!lastOne) {
		return undefined;
	}
	const homeWins = meetings.filter((m) => m.home > m.away).length;
	const side = (met === 1 ? lastOne.home > lastOne.away : homeWins * 2 >= met)
		? home
		: away;
	const wins = side === home ? homeWins : met - homeWins;
	return {
		kind: "met",
		topic: "meetings",
		weight: 16,
		side,
		heads: [],
		says: [
			wins * 2 === met
				? `the two schools split their ${numWord(met)} meetings this season`
				: met === 1
					? `{t} won their only meeting this season, ${scoreOf(lastOne.home, lastOne.away)}`
					: wins === met
						? `{t} {t:have} beaten {o} ${numWord(met)} times already this season`
						: `{t} won ${numWord(wins)} of ${numWord(met)} meetings this season`,
		],
	};
};

export const tourneyStorylines = (game: PreviewGame): Storyline[] => {
	const { home, away, tourney } = game;
	if (!tourney) {
		return [];
	}
	const { kind, name, left, region } = tourney;
	const { nm } = wordsOf(game);
	const met = kind === "event" ? undefined : meetingsLine(game);
	const more = met ? [met] : [];
	const [a, h] = [nm(away), nm(home)];
	const base = { kind: "series", topic: "series" };
	const the = `the ${name}`;
	if (left === undefined) {
		// ("3rd Place")
		const place = { "3": "third", "5": "fifth", "7": "seventh" }[
			tourney.round[0]!
		];
		// (An event's games among those who have lost are for a place at most.)
		return place
			? [
					{
						...base,
						kind: "tourney",
						weight: 12,
						heads: [`${a}, ${h} play for ${place} place at ${name}`],
						opens: [
							`Neither one is taking the trophy home, but {h} or {a} can still leave ${the} on a win.`,
						],
						says: [`${place} place is on the line`],
					},
					...more,
				]
			: more;
	}
	const next = tourney.next ? roundWords(tourney.next) : undefined;
	const round = roundWords(tourney.round);
	const national = kind === "ncaa";
	const [fav, under]: [PreviewSide, PreviewSide] =
		(home.seed ?? 0) <= (away.seed ?? 0) ? [home, away] : [away, home];
	const gap =
		fav.seed !== undefined && under.seed !== undefined
			? under.seed - fav.seed
			: 0;

	if (left === 0) {
		const title = national ? "the national title" : `the ${name} title`;
		return [
			{
				...base,
				weight: national ? 110 : kind === "event" ? 34 : 60,
				heads: [
					`${a}, ${h} play for ${title}`,
					`${cap(title)} is on the line: ${a} against ${h}`,
				],
				opens: national
					? [
							`Every other season in the country is over. {h} or {a} gets to be the last one standing {tonight}.`,
							`{h} and {a} have one game left, and it is for the national title.`,
							`It started with a whole bracket. It ends with {h}, {a} and one game for everything.`,
						]
					: kind === "confTourney"
						? [
								`${cap(title)} goes to the winner, and a place in the national bracket goes with it.`,
								`{h} and {a} are the last two standing at ${the}. The winner takes the trophy and the automatic bid.`,
								`One game decides ${the}. There is an automatic bid waiting for whoever wins it.`,
							]
						: [
								`{h} and {a} have outlasted everybody else at ${the}. One of them leaves with the trophy.`,
								`There is a trophy in this one. The winner of {h} and {a} takes ${title}.`,
							],
			},
			...more,
		];
	}

	const [F, U] = fav === home ? ["h", "a"] : ["a", "h"];
	const early = kind === "event";
	const weight = national
		? 66 + Math.max(0, 5 - left) * 7
		: early
			? 13
			: 26 + Math.max(0, 3 - left) * 5;
	return [
		{
			...base,
			// (Short of the national one it's one more thing about the game.)
			...(national ? {} : { kind: "tourney" }),
			weight,
			...(national
				? {}
				: { says: [`a spot in the ${next} of ${the} goes to the winner`] }),
			heads: early
				? [
						`${a}, ${h} meet at ${name}`,
						`${a} faces ${h} for spot in ${name} ${next}`,
					]
				: [
						`${a}, ${h} play for spot in the ${next}`,
						...(national
							? [
									`${a} faces ${h} with season on the line`,
									`Win or go home: ${a} against ${h}`,
								]
							: [
									`${a} meets ${h} in ${name} ${round.replace(/s$/, "")}`,
									...(gap >= 4
										? [
												`${nm(under)} tries to end ${nm(fav)}'s run at ${name} early`,
											]
										: []),
								]),
						...(national && gap >= 5
							? [
									`${nm(under)} tries to knock out ${nm(fav)}`,
									`${nm(fav)} tries to get past ${nm(under)}${region ? ` in the ${region}` : ""}`,
								]
							: []),
					],
			opens: early
				? [
						`The winner moves on to the ${next} of ${the}. The loser stays and plays for less.`,
						`{h} and {a} meet in the ${round} of ${the}.`,
					]
				: national
					? [
							...(gap >= 5
								? [
										`On paper this one belongs to {${F}!}, a No. ${fav.seed} seed against a No. ${under.seed}. The bracket has been wrong about that before.`,
										`This is the kind of game that ruins brackets. {${U}}, a No. ${under.seed} seed, {${U}:get} a shot at No. ${fav.seed} seed {${F}!}.`,
									]
								: gap <= 1 && fav.seed !== undefined && under.seed !== undefined
									? [
											fav.seed === under.seed
												? `Both are No. ${fav.seed} seeds, and only one is going to the ${next}.`
												: `A No. ${fav.seed} seed against a No. ${under.seed} is close to even on paper. The winner goes to the ${next}.`,
										]
									: []),
							`The winner goes to the ${next}. The loser's season is over.`,
							`{h} or {a}, somebody is playing a last game of the season {tonight}. The other one is off to the ${next}.`,
							`There is no making up for a loss from here on. {h} and {a} have one game to get to the ${next}.`,
							...(left === 2
								? [
										`Forty minutes stand between one of these teams and the ${next}. {h} and {a} {tonight} find out which.`,
									]
								: []),
						]
					: [
							`One of these two is about to watch the rest of ${the} on television. The other is in the ${next}.`,
							`A spot in the ${next} of ${the} is there for {h} or {a}.`,
							...(gap > 0
								? [
										`{h}, the No. ${home.seed} seed, and {a}, No. ${away.seed}, meet with a spot in the ${next} of ${the} waiting for the winner.`,
									]
								: []),
							...(left === 1
								? [
										`{h} and {a} are each a win from playing for the ${name} title.`,
									]
								: []),
							`The winner moves on to the ${next} of ${the}. The loser is done with it.`,
							`{h} and {a} meet in the ${round} of ${the}, and only one of them gets another game in it.`,
							...(gap >= 4
								? [
										`{${F}} {${F}:come} in as the No. ${fav.seed} seed at ${the}. {${U}}, No. ${under.seed}, would love to be the one to end that early.`,
									]
								: []),
						],
		},
		...more,
	];
};
