import { useEffect, useState, type ReactNode } from "react";
import { LeagueWord } from "./LeagueWord.tsx";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import {
	StoryBanner,
	StoryFace as Face,
	StoryLogo as Logo,
	StoryPlayer,
	type StorySlide as Slide,
} from "./StoryPlayer.tsx";
import { PlayCourt, playTitle } from "./LeagueHub/FrontPage.tsx";
import type {
	ReviewPlay,
	ReviewPlayer,
	ReviewTeam,
	SeasonReview as Review,
} from "../../worker/util/seasonReview.ts";

// THE SEASON IN REVIEW: a finished season a slide at a time, tapped through
// like a story (StoryPlayer.tsx) - the champions and their run, the title
// game in 3D, the awards and their voting, the standings, the playoffs, the
// leaders, the best games, the streaks, the rookies, the breakouts, the
// moves, the injuries, the plays of the year in 3D, your season, and who
// retired. Opened from the Season Summary.

const record = (t: ReviewTeam) =>
	helpers.formatRecord({ won: t.won, lost: t.lost, tied: t.tied, otl: t.otl });

const teamName = (t: ReviewTeam) => `${t.region} ${t.name}`;

const PlayerLink = ({ p }: { p: { pid: number; name: string } }) => (
	<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
);

// A slide's heading, and the line under it.
const Head = ({ title, sub }: { title: ReactNode; sub?: ReactNode }) => (
	<>
		<h2 className="sr-h">{title}</h2>
		{sub ? <p className="sr-sub">{sub}</p> : null}
	</>
);

const Section = ({ children }: { children: ReactNode }) => (
	<h3 className="sr-section">{children}</h3>
);

// A team in a table: its logo and its name.
const TeamCell = ({ t, full = false }: { t: ReviewTeam; full?: boolean }) => (
	<div className="sr-team">
		<Logo team={t} className="sr-logo" />
		<span>{full ? teamName(t) : t.abbrev}</span>
	</div>
);

// A man's team by its full name (its abbreviation, if it's gone).
const TeamOf = ({ tid, abbrev }: { tid: number; abbrev: string }) => {
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const t = teamInfoCache[tid];
	return <>{t ? `${t.region} ${t.name}` : abbrev}</>;
};

// A name, and a line under it.
const Who = ({ name, sub }: { name: ReactNode; sub?: ReactNode }) => (
	<div className="sr-who">
		<div>{name}</div>
		{sub ? <div className="sr-who-sub">{sub}</div> : null}
	</div>
);

// His face in a table's first column.
const FaceCell = ({
	p,
	season,
}: {
	p: { pid: number; colors?: string[] };
	season: number;
}) => (
	<td className="sr-pic-cell">
		<Face
			pid={p.pid}
			season={season}
			team={p.colors ? { colors: p.colors } : undefined}
		/>
	</td>
);

const Table = ({
	head,
	children,
	className,
}: {
	head?: ReactNode;
	children: ReactNode;
	className?: string;
}) => (
	<table
		className={
			className
				? `table table-sm sr-table ${className}`
				: "table table-sm sr-table"
		}
	>
		{head ? (
			<thead>
				<tr>{head}</tr>
			</thead>
		) : null}
		<tbody>{children}</tbody>
	</table>
);

// A table of men: face, name with a line under it, then numbers.
const PeopleTable = <T extends ReviewPlayer>({
	season,
	rows,
	labels,
	sub,
	values,
}: {
	season: number;
	rows: T[];
	labels: string[];
	sub: (p: T) => ReactNode;
	values: (p: T) => ReactNode[];
}) => (
	<Table
		head={
			<>
				<th />
				<th>Player</th>
				{labels.map((label) => (
					<th key={label} className="sr-num">
						{label}
					</th>
				))}
			</>
		}
	>
		{rows.map((p, i) => (
			<tr key={`${p.pid}:${i}`}>
				<FaceCell p={p} season={season} />
				<td>
					<Who name={<PlayerLink p={p} />} sub={sub(p)} />
				</td>
				{values(p).map((value, j) => (
					<td key={j} className="sr-num">
						{value}
					</td>
				))}
			</tr>
		))}
	</Table>
);

const periodText = (p: ReviewPlay) =>
	p.period <= p.numPeriods
		? helpers.ordinal(p.period)
		: p.period - p.numPeriods === 1
			? "OT"
			: `${p.period - p.numPeriods}OT`;
const clockText = (s: number) => {
	const m = Math.floor(s / 60);
	const sec = Math.floor(s - m * 60);
	return `${m}:${String(sec).padStart(2, "0")}`;
};

// A play on the 3D court: what it was, and the play itself.
// (The court takes its own taps: see StoryPlayer's sr-own.)
const PlaySlideBody = ({ what, play }: { what: string; play: ReviewPlay }) => {
	const [home, away] = play.abbrevs;
	return (
		<>
			<Head
				title={playTitle(play)}
				sub={
					<>
						{what} · {away} {play.score[1]}, {home} {play.score[0]} ·{" "}
						{periodText(play)} {clockText(play.clock)}
						{play.ast ? ` · from ${play.ast}` : ""}
						{play.playoffs ? " · Playoffs" : ""}
					</>
				}
			/>
			<div className="sr-clip sr-own">
				<PlayCourt play={play} />
			</div>
		</>
	);
};

// How many plays of the year get a slide of their own.
const NUM_PLAY_SLIDES = 5;
// The other awards, this many to a slide.
const AWARDS_SHOWN = 6;

const buildSlides = (review: Review, onClose: () => void) => {
	const { season } = review;
	const slides: Slide[] = [];
	const champ = review.champion;

	slides.push({
		key: "cover",
		body: (
			<div className="sr-center">
				{champ ? <Logo team={champ} className="sr-cover-logo" /> : null}
				<h2 className="sr-cover-title">{season}</h2>
				<div className="sr-cover-sub">Season in Review</div>
				<div className="sr-hint">Tap to start</div>
			</div>
		),
	});

	if (champ) {
		slides.push({
			key: "champ",
			body: (
				<>
					<StoryBanner team={champ} />
					<div className="mt-3">
						<Head
							title={teamName(champ)}
							sub={`Champions · ${record(champ)}${champ.seed !== undefined ? ` · No. ${champ.seed} seed` : ""}`}
						/>
					</div>
					{champ.path.length > 0 ? (
						<Table
							head={
								<>
									<th>Round</th>
									<th>Opponent</th>
									<th className="sr-num">Series</th>
								</>
							}
						>
							{champ.path.map((s) => (
								<tr key={s.round}>
									<td>{helpers.upperCaseFirstLetter(s.round)}</td>
									<td>
										<TeamCell t={s.opp} />
									</td>
									<td className="sr-num">
										{s.won}-{s.lost}
									</td>
								</tr>
							))}
						</Table>
					) : null}
				</>
			),
		});
		const clinch = champ.clinch[0];
		if (clinch) {
			slides.push({
				key: "clinch",
				body: <PlaySlideBody what="Title game" play={clinch} />,
			});
		}
	}

	const playerSlide = (
		key: string,
		title: string,
		p: ReviewPlayer,
		note?: string,
		ballot: Review["awards"][number]["ballot"] = [],
	): Slide => ({
		key,
		body: (
			<>
				<Head title={title} sub={note} />
				<div className="sr-hero">
					<Face
						pid={p.pid}
						season={season}
						size="lg"
						team={p.colors ? { colors: p.colors } : undefined}
					/>
					<div className="sr-hero-main">
						<h3 className="sr-hero-name">
							<PlayerLink p={p} />
						</h3>
						<div className="sr-hero-line">
							<TeamOf tid={p.tid} abbrev={p.abbrev} />
						</div>
					</div>
				</div>
				{p.stats.length > 0 ? (
					<Table
						head={p.stats.map((stat) => (
							<th key={stat.label} className="sr-num">
								{stat.label}
							</th>
						))}
					>
						<tr>
							{p.stats.map((stat) => (
								<td key={stat.label} className="sr-num">
									{stat.value}
								</td>
							))}
						</tr>
					</Table>
				) : null}
				{ballot.length > 0 ? (
					<>
						<Section>Voting</Section>
						<Table>
							{[p, ...ballot].map((other, i) => (
								<tr key={other.pid}>
									<td className="sr-muted">{i + 1}</td>
									<td>
										<PlayerLink p={other} />
									</td>
									<td className="sr-num sr-muted">{other.abbrev}</td>
								</tr>
							))}
						</Table>
					</>
				) : null}
			</>
		),
	});

	// The MVPs get a slide of their own, finals first; the rest a table.
	const big = review.awards.filter((award) => award.big);
	const regular = big.filter((award) => award.note === "Per game");
	for (const award of [
		...big.filter((award) => !regular.includes(award)),
		...regular,
	]) {
		slides.push(
			playerSlide(
				award.name,
				award.name,
				award.player,
				award.note,
				award.ballot,
			),
		);
	}
	const rest = review.awards.filter((award) => !big.includes(award));
	for (let i = 0; i < rest.length; i += AWARDS_SHOWN) {
		const group = rest.slice(i, i + AWARDS_SHOWN);
		slides.push({
			key: `awards${i}`,
			body: (
				<>
					<Head title="Awards" />
					<Table
						head={
							<>
								<th />
								<th>Award</th>
								<th>Runner-up</th>
							</>
						}
					>
						{group.map((award) => (
							<tr key={award.name}>
								<FaceCell p={award.player} season={season} />
								<td>
									<Who
										name={award.name}
										sub={
											<>
												<PlayerLink p={award.player} /> {award.player.abbrev}
											</>
										}
									/>
								</td>
								<td className="sr-muted">
									{award.ballot[0] ? <PlayerLink p={award.ballot[0]} /> : null}
								</td>
							</tr>
						))}
					</Table>
				</>
			),
		});
	}

	const { standings } = review;
	if (standings.best.length > 0) {
		const moves = (
			label: string,
			list: { team: ReviewTeam; before: ReviewTeam }[],
		) =>
			list.length > 0 ? (
				<>
					<Section>{label}</Section>
					<Table
						head={
							<>
								<th>Team</th>
								<th className="sr-num">Last season</th>
								<th className="sr-num">This season</th>
							</>
						}
					>
						{list.map(({ team, before }) => (
							<tr key={team.tid}>
								<td>
									<TeamCell t={team} full />
								</td>
								<td className="sr-num sr-muted">{record(before)}</td>
								<td className="sr-num">{record(team)}</td>
							</tr>
						))}
					</Table>
				</>
			) : null;
		const records = (list: ReviewTeam[]) => (
			<Table>
				{list.map((t) => (
					<tr key={t.tid}>
						<td>
							<TeamCell t={t} full />
						</td>
						<td className="sr-num">{record(t)}</td>
					</tr>
				))}
			</Table>
		);
		slides.push({
			key: "standings",
			body: (
				<>
					<Head title="Standings" />
					<Section>Best records</Section>
					{records(standings.best)}
					{moves("Most improved", standings.risers)}
					{moves("Fell off", standings.fallers)}
					{standings.worst ? (
						<>
							<Section>Worst record</Section>
							{records([standings.worst])}
						</>
					) : null}
				</>
			),
		});
	}

	const po = review.playoffs;
	if (po) {
		slides.push({
			key: "playoffs",
			body: (
				<>
					<Head
						title="Playoffs"
						sub={`${po.series} series · ${po.sweeps} ${po.sweeps === 1 ? "sweep" : "sweeps"} · ${po.deciders} went the distance`}
					/>
					{po.upsets.length > 0 ? (
						<>
							<Section>{po.upsets.length === 1 ? "Upset" : "Upsets"}</Section>
							<Table
								head={
									<>
										<th>Series</th>
										<th className="sr-num">Result</th>
									</>
								}
							>
								{po.upsets.map((u) => (
									<tr key={`${u.round}${u.winner.tid}`}>
										<td>
											<Who
												name={
													<div className="sr-team">
														<Logo team={u.winner} className="sr-logo" />
														<span>
															{u.winner.abbrev} over {u.loser.abbrev}
														</span>
													</div>
												}
												sub={`${helpers.upperCaseFirstLetter(u.round)} · ${record(u.winner)} vs ${record(u.loser)}`}
											/>
										</td>
										<td className="sr-num">
											{u.won}-{u.lost}
										</td>
									</tr>
								))}
							</Table>
						</>
					) : null}
				</>
			),
		});
	}

	if (review.leaders.length > 0) {
		slides.push({
			key: "leaders",
			body: (
				<>
					<Head
						title={
							<>
								<LeagueWord college={false} /> leaders
							</>
						}
						sub="Per game"
					/>
					<Table>
						{review.leaders.map((row) => (
							<tr key={row.label}>
								<FaceCell p={row.player} season={season} />
								<td>
									<Who
										name={<PlayerLink p={row.player} />}
										sub={`${row.label} · ${row.player.abbrev}`}
									/>
								</td>
								<td className="sr-num">{row.value}</td>
							</tr>
						))}
					</Table>
				</>
			),
		});
	}

	if (review.bestGames.length > 0) {
		slides.push({
			key: "games",
			body: (
				<>
					<Head title="Best games" />
					<PeopleTable
						season={season}
						rows={review.bestGames}
						labels={["PTS", "REB", "AST"]}
						sub={(game) => {
							const more = game.line
								.slice(3)
								.map((stat) => `${stat.value} ${stat.label}`);
							return [
								`${game.abbrev} vs ${game.opp}, ${game.result}`,
								...(game.playoffs ? ["Playoffs"] : []),
								...more,
							].join(" · ");
						}}
						values={(game) => game.line.slice(0, 3).map((stat) => stat.value)}
					/>
				</>
			),
		});
	}

	const { streaks } = review;
	if (streaks.won || streaks.blowout || streaks.shootout) {
		const row = (
			key: string,
			t: ReviewTeam,
			name: ReactNode,
			label: string,
			value: ReactNode,
		) => (
			<tr key={key}>
				<td>
					<Who
						name={
							<div className="sr-team">
								<Logo team={t} className="sr-logo" />
								<span>{name}</span>
							</div>
						}
						sub={label}
					/>
				</td>
				<td className="sr-num">{value}</td>
			</tr>
		);
		slides.push({
			key: "streaks",
			body: (
				<>
					<Head title="Streaks and blowouts" />
					<Table>
						{streaks.won
							? row(
									"won",
									streaks.won.team,
									teamName(streaks.won.team),
									"Longest winning streak",
									`${streaks.won.n} games`,
								)
							: null}
						{streaks.lost
							? row(
									"lost",
									streaks.lost.team,
									teamName(streaks.lost.team),
									"Longest losing streak",
									`${streaks.lost.n} games`,
								)
							: null}
						{streaks.blowout
							? row(
									"blowout",
									streaks.blowout.winner,
									`${streaks.blowout.winner.abbrev} over ${streaks.blowout.loser.abbrev}`,
									"Biggest win",
									streaks.blowout.score,
								)
							: null}
						{streaks.shootout
							? row(
									"shootout",
									streaks.shootout.home,
									`${streaks.shootout.away.abbrev} at ${streaks.shootout.home.abbrev}`,
									"Most points",
									streaks.shootout.score,
								)
							: null}
					</Table>
				</>
			),
		});
	}

	if (review.rookies.length > 0) {
		const labels = review.rookies[0]!.stats.map((stat) => stat.label);
		slides.push({
			key: "rookies",
			body: (
				<>
					<Head title="Rookies" sub="Per game" />
					<PeopleTable
						season={season}
						rows={review.rookies}
						labels={labels}
						sub={(p) => `${p.abbrev} · ${p.pick}`}
						values={(p) => p.stats.map((stat) => stat.value)}
					/>
				</>
			),
		});
	}

	if (review.breakouts.length > 0) {
		slides.push({
			key: "breakouts",
			body: (
				<>
					<Head title="Breakouts" sub="Points per game" />
					<PeopleTable
						season={season}
						rows={review.breakouts}
						labels={["Last", "This"]}
						sub={(p) => p.abbrev}
						values={(p) => [
							<span key="b" className="sr-muted">
								{p.before.toFixed(1)}
							</span>,
							p.after.toFixed(1),
						]}
					/>
				</>
			),
		});
	}

	if (review.trades.length > 0 || review.signings.length > 0) {
		slides.push({
			key: "moves",
			body: (
				<>
					<Head title="Moves" />
					{review.trades.length > 0 ? (
						<>
							<Section>
								{review.trades.length === 1
									? "Biggest trade"
									: "Biggest trades"}
							</Section>
							<table className="table table-sm sr-table sr-trade">
								{review.trades.map((trade, i) => (
									<tbody key={i}>
										{trade.teams.map((side) => (
											<tr key={side.team.tid}>
												<td>
													<TeamCell t={side.team} />
												</td>
												<td>
													<span className="sr-muted">Got </span>
													{side.got.join(", ")}
												</td>
											</tr>
										))}
									</tbody>
								))}
							</table>
						</>
					) : null}
					{review.signings.length > 0 ? (
						<>
							<Section>Biggest signings</Section>
							<PeopleTable
								season={season}
								rows={review.signings}
								labels={["Per year"]}
								sub={(p) => `${p.abbrev} · through ${p.exp}`}
								values={(p) => [helpers.formatCurrency(p.amount / 1000, "M")]}
							/>
						</>
					) : null}
				</>
			),
		});
	}

	if (review.injuries.length > 0) {
		slides.push({
			key: "injuries",
			body: (
				<>
					<Head title="Lost time" />
					<PeopleTable
						season={season}
						rows={review.injuries}
						labels={["Games"]}
						sub={(p) => `${p.abbrev} · ${p.type}`}
						values={(p) => [p.games]}
					/>
				</>
			),
		});
	}

	const plays = review.plays
		.filter((p) => !champ?.clinch.some((c) => c.gid === p.gid && c.i === p.i))
		.slice(0, NUM_PLAY_SLIDES);
	// (Counted down, the biggest last.)
	plays.reverse().forEach((play, k) => {
		slides.push({
			key: `play${play.gid}:${play.i}`,
			body: (
				<PlaySlideBody
					what={`No. ${plays.length - k} play of the year`}
					play={play}
				/>
			),
		});
	});

	const user = review.user;
	if (user) {
		slides.push({
			key: "user",
			body: (
				<>
					<StoryBanner team={user} />
					<div className="mt-3">
						<Head
							title={teamName(user)}
							sub={`Your season · ${user.result}${user.seed !== undefined ? ` as the No. ${user.seed} seed` : ""}`}
						/>
					</div>
					<Table>
						<tr>
							<td>Record</td>
							<td className="sr-num">{record(user)}</td>
						</tr>
						{user.before ? (
							<tr>
								<td>Last season</td>
								<td className="sr-num">{record(user.before)}</td>
							</tr>
						) : null}
						{user.streak !== undefined ? (
							<tr>
								<td>Longest winning streak</td>
								<td className="sr-num">{user.streak} games</td>
							</tr>
						) : null}
					</Table>
					{user.best ? (
						<>
							<Section>Best player</Section>
							<PeopleTable
								season={season}
								rows={[user.best]}
								labels={["WS"]}
								sub={(p) =>
									p.stats
										.map((stat) => `${stat.value} ${stat.label}`)
										.join(" · ")
								}
								values={(p) => [p.ws.toFixed(1)]}
							/>
						</>
					) : null}
				</>
			),
		});
	}

	if (review.retired.length > 0 || review.hallOfFame.length > 0) {
		slides.push({
			key: "retired",
			body: (
				<>
					<Head title="Farewell" />
					{review.retired.length > 0 ? (
						<PeopleTable
							season={season}
							rows={review.retired}
							labels={["Seasons", "WS"]}
							sub={(p) => `${p.abbrev} · ${p.from}-${p.to}`}
							values={(p) => [p.stats[0]?.value, p.ws.toFixed(1)]}
						/>
					) : null}
					{review.hallOfFame.length > 0 ? (
						<>
							<Section>Into the Hall of Fame</Section>
							<p className="mb-0">
								{review.hallOfFame.map((p, i) => (
									<span key={p.pid}>
										{i > 0 ? ", " : ""}
										<PlayerLink p={p} />
									</span>
								))}
							</p>
						</>
					) : null}
				</>
			),
		});
	}

	slides.push({
		key: "end",
		body: (
			<div className="sr-center">
				{champ ? <Logo team={champ} className="sr-cover-logo" /> : null}
				<div className="sr-cover-sub mt-0">That was</div>
				<h2 className="sr-cover-title">{season}</h2>
				<button
					type="button"
					className="btn btn-primary sr-done"
					onClick={onClose}
				>
					Done
				</button>
			</div>
		),
	});

	return slides;
};

export const SeasonReview = ({
	season,
	onClose,
}: {
	season: number;
	onClose: () => void;
}) => {
	const [review, setReview] = useState<Review | undefined | null>(null);

	useEffect(() => {
		let cancelled = false;
		(async () => {
			const value = await toWorker("main", "getSeasonReview", season);
			if (!cancelled) {
				setReview(value);
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [season]);

	return (
		<StoryPlayer
			title={`${season} Season in Review`}
			slides={review ? buildSlides(review, onClose) : []}
			loading={review === null}
			empty="Nothing to review yet."
			onClose={onClose}
		/>
	);
};

export const SeasonReviewButton = ({ season }: { season: number }) => {
	const [open, setOpen] = useState(false);
	if (__SPORT !== "basketball") {
		return null;
	}
	return (
		<>
			<button
				type="button"
				className="btn btn-primary mt-3 mb-3"
				onClick={() => setOpen(true)}
			>
				Season in review
			</button>
			{open ? (
				<SeasonReview season={season} onClose={() => setOpen(false)} />
			) : null}
		</>
	);
};
