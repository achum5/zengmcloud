import { type Edition, type Kit, kitsFor, type TeamDress } from "./figure.ts";
import { dressKit, type KitArt, kitArtsFor } from "./kitArt.ts";

// A TEAM'S UNIFORM AS ITS GAMES HAVE IT, for everything of it shown outside
// one: a jersey held up at a press conference, those on their hangers in its
// locker room. At home or on the road, from its own picture where the league
// gives it one (see kitArt.ts), in its colors where not - never one of the
// two without the other asked for, and only the one of them that is worn:
// each is megabytes of pixels. (The men themselves are dressed by the court,
// their side of it saying which: see courtLooks.ts.)
export type TeamUniform = {
	// In its picture's colors and lettering already, if it has one.
	kit: Kit;
	art?: KitArt;
};

export const teamUniform = (
	team: TeamDress | undefined,
	edition: Edition,
	art: KitArt | undefined,
): TeamUniform => {
	const [road, home] = kitsFor(team, team);
	return {
		kit: dressKit(edition === "home" ? home : road, art),
		...(art ? { art } : {}),
	};
};

// (Its picture not in by then - a host that doesn't answer -, what waits for
// it goes on in the team's plain one, ms.)
const PICTURE_MOST_MS = 5000;

export const loadTeamUniform = async (
	team: TeamDress & { jerseySkins?: { home?: string; away?: string } },
	edition: Edition,
	// The league's links to pictures, by id (see kitArt.ts kitArtsFor).
	links: Parameters<typeof kitArtsFor>[1],
): Promise<TeamUniform> => {
	const skin = team.jerseySkins?.[edition === "home" ? "home" : "away"];
	let art: KitArt | undefined;
	if (skin !== undefined) {
		let timer: ReturnType<typeof setTimeout> | undefined;
		art = await Promise.race([
			kitArtsFor([[skin]], links).then(
				([its]) => its,
				() => undefined,
			),
			new Promise<undefined>((resolve) => {
				timer = setTimeout(() => {
					resolve(undefined);
				}, PICTURE_MOST_MS);
			}),
		]);
		clearTimeout(timer);
	}
	return teamUniform(team, edition, art);
};
