import { TeamLogoInline } from "../../components/TeamLogoInline.tsx";
import { NationalTag } from "../../components/NationalTag.tsx";
import { matchupVars } from "../../components/TeamBanner.tsx";
import { helpers } from "../../util/helpers.ts";
import {
	matchupBar,
	type MatchupBoxScore,
	type MatchupTeam as Team,
} from "./matchupFacts.ts";

// One team's end of the header, in its colors as the game's banner has them
// (see MatchupBanner): its stripes at the end, its logo, the city small over
// the name, and its record (a playoff game: its seed, by its name) toward the
// middle. The home side the mirror of the away side.
const MatchupTeam = ({
	t,
	side,
	seed,
	record,
	kicker,
}: {
	t: Team;
	side: 0 | 1;
	seed?: number;
	record?: string;
	kicker?: string;
}) => (
	// (Its class written out whole: the production build keeps only the class
	// names it finds in the code as they are.)
	<div
		className={
			side === 0
				? "live-matchup-half live-matchup-half-0"
				: "live-matchup-half live-matchup-half-1"
		}
	>
		<div className="live-matchup-stripes" aria-hidden>
			<span />
			<span />
			<span />
		</div>
		<TeamLogoInline
			className="live-matchup-logo"
			imgURL={t.imgURL}
			imgURLSmall={t.imgURLSmall}
			alt={t.abbrev}
			size={28}
		/>
		<div className="live-matchup-words">
			{kicker ? <div className="live-matchup-kicker">{kicker}</div> : null}
			<div className="live-matchup-name">
				{seed !== undefined ? (
					<span className="live-matchup-seed">{seed}</span>
				) : null}
				<span className="live-matchup-name-full">{t.name || t.abbrev}</span>
				<span className="live-matchup-name-short">{t.abbrev}</span>
			</div>
			{record ? <div className="live-matchup-record">{record}</div> : null}
		</div>
	</div>
);

// THE LIVE GAME'S HEADER, in place of the title bar: the game's banner (see
// MatchupBanner) as a bar - each team's half in its colors, split on a slant,
// with its record as it came in (a playoff game: its seed) - and in the dark
// box over the split, what game it is ("1st round · Game 3", "Play-In",
// "Regular season") over the series going in, the line and the total, the
// network's logo by them if it's on one.
export const MatchupLine = ({ boxScore }: { boxScore: MatchupBoxScore }) => {
	const [home, away] = boxScore.teams;
	const real = home.tid >= 0 && away.tid >= 0 && !boxScore.exhibition;
	const playIn = boxScore.gamecast?.playIn;
	const seedOf = (t: Team) =>
		real && boxScore.playoffs
			? (playIn?.seeds[t.tid] ?? t.playoffs?.seed)
			: undefined;
	const recordOf = (t: Team) =>
		real && !boxScore.playoffs && t.won !== undefined && t.lost !== undefined
			? helpers.formatRecord({
					won: t.won,
					lost: t.lost,
					tied: t.tied,
					otl: t.otl,
				})
			: undefined;
	// (An exhibition's sides: the season each is from, by the city.)
	const kickerOf = (t: Team) =>
		[t.season, t.region].filter((x) => x !== undefined && x !== "").join(" ");
	const { kind, series, lines } = matchupBar(boxScore);
	const fullName = (t: Team) =>
		[t.region, t.name].filter(Boolean).join(" ") || t.abbrev;
	// (In a wrapper: the bar is sized to its own width - see light.scss.)
	return (
		<div className="live-matchup-wrap">
			<div
				className="live-matchup"
				style={matchupVars(away.colors, home.colors)}
			>
				<h1 className="visually-hidden">
					{fullName(away)} at {fullName(home)}
				</h1>
				<MatchupTeam
					t={away}
					side={0}
					seed={seedOf(away)}
					record={recordOf(away)}
					kicker={kickerOf(away)}
				/>
				<div className="live-matchup-mid">
					<div className="live-matchup-box">
						{boxScore.national ? (
							<NationalTag
								className="live-matchup-national"
								tag={boxScore.national}
							/>
						) : null}
						<div className="live-matchup-text">
							<div className="live-matchup-kind">
								{/* (Too long for a phone: onto two lines between its
								    parts, not inside one.) */}
								{kind
									.split(" · ")
									.map((x) => x.replaceAll(" ", "\u00a0"))
									.join("\u00a0· ")}
							</div>
							{series || lines.length > 0 ? (
								<div className="live-matchup-facts">
									{series ? (
										<span className="live-matchup-series">{series}</span>
									) : null}
									{series && lines.length > 0 ? (
										<span className="live-matchup-dot"> · </span>
									) : null}
									{lines.length > 0 ? (
										<span className="live-matchup-lines">
											{/* (Each one whole on a line.) */}
											{lines
												.map((x) => x.replaceAll(" ", "\u00a0"))
												.join(" · ")}
										</span>
									) : null}
								</div>
							) : null}
						</div>
					</div>
				</div>
				<MatchupTeam
					t={home}
					side={1}
					seed={seedOf(home)}
					record={recordOf(home)}
					kicker={kickerOf(home)}
				/>
			</div>
		</div>
	);
};
