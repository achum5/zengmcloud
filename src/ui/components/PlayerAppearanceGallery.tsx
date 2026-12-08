import clsx from "clsx";
import { Modal } from "./Modal.tsx";
import { PlayerPicture } from "./PlayerPicture.tsx";
import { TeamLogoInline } from "./TeamLogoInline.tsx";
import {
	appearanceForSeason,
	lookStepped,
} from "../../common/playerAppearance.ts";
import type { PlayerAppearance } from "../../common/playerAppearance.ts";
import { DEFAULT_JERSEY, DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import { helpers } from "../util/helpers.ts";
import type { FaceConfig } from "facesjs";

// The team a player suited up for in one season, as that team looked THEN.
export type AppearanceTeam = {
	abbrev: string;
	colors: [string, string, string];
	// The team's mark that season. Optional because plenty of leagues have no
	// logos at all, in which case the stint heading falls back to a colour dot.
	imgURL?: string;
	imgURLSmall?: string;
	jersey?: string;
	name: string;
	region: string;
	jerseyNumber?: string;
	// A school: that season's game log is his college games.
	college?: boolean;
	// Whose look it is (its jersey picture on his face, see MyFace).
	tid?: number;
};

export type UniformStint = {
	team?: AppearanceTeam;
	seasons: number[];
};

// Consecutive seasons in the same uniform.
//
// Without this the gallery is one undifferentiated wall of heads, and the thing
// it is actually showing - a career in four jerseys - is the part you have to
// squint to find. Grouped, the stints ARE the structure.
//
// The key includes the jersey NUMBER as well as the team, which is how the
// jersey numbers already group on the player page: changing number is a
// different-looking season, and splitting there keeps the two displays telling
// the same story.
export const groupSeasonsByUniform = (
	seasons: number[],
	teams: Record<number, AppearanceTeam | undefined> | undefined,
): UniformStint[] => {
	const stints: UniformStint[] = [];
	let prevKey: string | undefined;
	for (const season of seasons) {
		const team = teams?.[season];
		const key = team
			? JSON.stringify([
					team.region,
					team.name,
					team.abbrev,
					team.colors,
					team.jersey,
					team.jerseyNumber,
				])
			: "";
		if (stints.length === 0 || key !== prevKey) {
			stints.push({ team, seasons: [season] });
		} else {
			stints.at(-1)!.seasons.push(season);
		}
		prevKey = key;
	}
	return stints;
};

// A teamless stretch at the very start is the years before he was drafted -
// the scouting pool, not a gap in a career. Later on, teamless means what it
// says: he was out of the league that year.
export const stintLabel = (
	stint: UniformStint,
	index: number,
	// Where he was playing instead - his college (or high school, whichever he
	// is listed with), else his country.
	amateurLabel?: string,
): string => {
	if (stint.team) {
		return `${stint.team.region} ${stint.team.name}`;
	}
	if (index !== 0) {
		return "No team";
	}
	return amateurLabel ? `Draft prospect (${amateurLabel})` : "Draft prospect";
};

// What a stint is drawn in. A team stint wears the team; the teamless stretch
// at the very START of a career is the pre-draft years (see stintLabel), so it
// wears his college's or country's colors. A teamless stretch later on is a
// year out of the league, and stays neutral - he was not at college that year.
export const stintUniform = (
	stint: UniformStint,
	index: number,
	amateurUniform?: { colors: [string, string, string]; jersey?: string },
): { colors: [string, string, string]; jersey: string } => {
	const amateur = !stint.team && index === 0 ? amateurUniform : undefined;
	return {
		colors: stint.team?.colors ?? amateur?.colors ?? DEFAULT_TEAM_COLORS,
		jersey: stint.team?.jersey ?? amateur?.jersey ?? DEFAULT_JERSEY,
	};
};

// The stint heading's mark, logo or dot. One size for both so every team name
// starts at the same x down the modal, however many of them have a crest.
const MARK_SIZE = 22;

export const formatSeasonRange = (seasons: number[]): string => {
	const start = seasons[0];
	const end = seasons.at(-1);
	if (start === undefined || end === undefined) {
		return "";
	}
	return start === end ? String(start) : `${start}-${end}`;
};

// Every season of a career, the way Basketball Reference stacks a player's
// headshots. Faces age now, so a fifteen-year career genuinely has something
// to show: the clean-shaven rookie, the year the beard arrived, the season the
// hairline started going - and the year the uniform changed.
//
// Seasons come from the caller (the player's ratings rows, which exist for
// every season he was in the league) rather than from the stored history -
// the history only holds the seasons that CHANGED, and a gallery built from
// those would skip most of the career.
export const PlayerAppearanceGallery = ({
	name,
	seasons,
	player,
	teams,
	amateurUniform,
	highlightSeason,
	onHide,
	onRevert,
}: {
	name: string;
	seasons: number[];
	player: {
		pid: number;
		face?: FaceConfig;
		imgURL?: string;
		faceSourceURL?: string;
		appearances?: PlayerAppearance[];
	};
	// Uniform per season. A season with no entry is one he spent on nobody's
	// roster - a draft prospect's years in the scouting pool - and it draws in
	// the neutral default rather than being papered over with whatever team he
	// happens to be on today.
	teams?: Record<number, AppearanceTeam | undefined>;
	// His college's (or country's) colors, for the teamless stretch at the very
	// start - the scouting-pool years, which he spent in a college uniform
	// rather than in nobody's.
	amateurUniform?: {
		colors: [string, string, string];
		jersey?: string;
		label?: string;
	};
	highlightSeason?: number;
	onHide: () => void;
	// Put one season's look back to the season before it. Omitted where there
	// is nothing to write to (a read-only view), and the control is then not
	// offered at all.
	onRevert?: (season: number) => void;
}) => {
	const stints = groupSeasonsByUniform(seasons, teams);

	// His latest season shows p.face, the same face as the rest of the page;
	// every season before it shows the history. See playerAppearance.ts.
	const latestSeason = seasons.at(-1);
	const lookFor = (season: number) =>
		appearanceForSeason(player, season, latestSeason);

	// THE SEASONS THE LOOK TOOK A STEP IN - a beard, a line, a haircut - which
	// is the only place there is anything to undo. The slow aging every season
	// carries does not count. Compared against the season before it IN THIS
	// CAREER rather than the calendar year before, so a year out of the league
	// does not read as a change. The first season has nothing behind it.
	const previousSeason = new Map<number, number>();
	for (const [i, season] of seasons.entries()) {
		const previous = seasons[i - 1];
		if (
			previous !== undefined &&
			lookStepped(lookFor(previous), lookFor(season))
		) {
			previousSeason.set(season, previous);
		}
	}

	return (
		<Modal onHide={onHide} show size="lg" scrollable>
			<Modal.Header closeButton>
				<Modal.Title className="d-flex align-items-baseline gap-2">
					{name}
					<span className="fs-6 fw-normal text-body-secondary">
						{formatSeasonRange(seasons)}
					</span>
				</Modal.Title>
			</Modal.Header>
			<Modal.Body>
				{stints.map((stint, i) => {
					const team = stint.team;
					const { colors: stintColors, jersey: stintJersey } = stintUniform(
						stint,
						i,
						amateurUniform,
					);

					const logo = team?.imgURLSmall ?? team?.imgURL;

					return (
						<div key={i} className={i > 0 ? "mt-4" : undefined}>
							<div className="player-appearance-stint">
								{logo ? (
									<TeamLogoInline
										className="flex-shrink-0"
										imgURL={logo}
										size={MARK_SIZE}
									/>
								) : (
									<span
										className="player-appearance-mark"
										style={{ width: MARK_SIZE, height: MARK_SIZE }}
									>
										<span
											className="player-appearance-swatch"
											style={{
												backgroundColor: stintColors[0],
												borderColor: stintColors[2],
											}}
										/>
									</span>
								)}
								<span className="fw-bold text-truncate">
									{stintLabel(stint, i, amateurUniform?.label)}
								</span>
								{team?.jerseyNumber ? (
									<span className="text-body-secondary">
										#{team.jerseyNumber}
									</span>
								) : null}
								<span className="player-appearance-rule" />
								<span className="text-body-secondary flex-shrink-0">
									{formatSeasonRange(stint.seasons)}
								</span>
							</div>
							<div className="player-appearance-grid">
								{stint.seasons.map((season) => {
									const { face, imgURL } = lookFor(season);
									// Only a season he spent on a roster has a game log to open;
									// the years in the scouting pool have no games behind them.
									const Card = team ? "a" : "div";
									const revertTo = previousSeason.get(season);
									return (
										<div key={season} className="player-appearance-cell">
											<Card
												href={
													team
														? helpers.leagueUrl(
																team.college
																	? [
																			"player_game_log",
																			player.pid,
																			season,
																			"college",
																		]
																	: ["player_game_log", player.pid, season],
															)
														: undefined
												}
												// Deliberately no onClick handler: the router picks the
												// click up off document, and closing the modal here could
												// detach the anchor before the event ever gets there. The
												// whole view unmounts on navigation anyway.
												title={team ? `${season} game log` : undefined}
												className={clsx("player-appearance-card", {
													current: season === highlightSeason,
												})}
											>
												<div className="player-appearance-face">
													<PlayerPicture
														face={face}
														imgURL={imgURL}
														colors={stintColors}
														jersey={stintJersey}
														lazy
														season={team ? season : undefined}
														tid={team?.tid}
													/>
												</div>
												<div
													className="player-appearance-season"
													style={{
														backgroundColor: stintColors[0],
														borderTopColor: stintColors[2],
														color: stintColors[1],
													}}
												>
													{season}
												</div>
											</Card>
											{onRevert && revertTo !== undefined ? (
												<button
													type="button"
													className="player-appearance-revert"
													title={`Back to the ${revertTo} face`}
													onClick={() => {
														onRevert(season);
													}}
												>
													<span className="glyphicon glyphicon-fast-backward" />
												</button>
											) : null}
										</div>
									);
								})}
							</div>
						</div>
					);
				})}
			</Modal.Body>
		</Modal>
	);
};
