import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { formatGameDate } from "../../common/calendarDates.ts";
import { schoolUrlPart } from "../../common/college.ts";
import type { View } from "../../common/types.ts";

type Game = NonNullable<View<"collegeGame">["game"]>;
type Team = Game["teams"][number];

const KIND_TEXT: Record<Game["kind"], string | undefined> = {
	reg: undefined,
	conf: "Conference game",
	confTourney: "Conference tournament",
	ncaa: "National tournament",
	nit: "Invitational",
};

const schoolUrl = (t: Team, season: number) =>
	helpers.leagueUrl(["school", schoolUrlPart(t), season]);

const shooting = (made: number, att: number) => `${made}-${att}`;

const TeamBox = ({ t, season }: { t: Team; season: number }) => {
	// Starters first, then by minutes, as a box score reads.
	const players = [...t.players].sort((a, b) => b.gs - a.gs || b.min - a.min);
	return (
		<>
			<h3>
				<a href={schoolUrl(t, season)}>
					{t.region} {t.name}
				</a>
			</h3>
			<ResponsiveTableWrapper className="mb-3">
				<table className="table table-striped table-borderless table-sm table-hover sticky-x">
					<thead>
						<tr>
							<th>Name</th>
							<th>Pos</th>
							<th title="Minutes">MIN</th>
							<th title="Points">PTS</th>
							<th title="Rebounds">TRB</th>
							<th title="Assists">AST</th>
							<th title="Field Goals">FG</th>
							<th title="Three Pointers">3PT</th>
							<th title="Free Throws">FT</th>
							<th title="Offensive Rebounds">ORB</th>
							<th title="Turnovers">TOV</th>
							<th title="Steals">STL</th>
							<th title="Blocks">BLK</th>
							<th title="Personal Fouls">PF</th>
						</tr>
					</thead>
					<tbody>
						{players.map((p, i) => (
							<tr
								key={p.pid}
								className={i === 4 && p.gs > 0 ? "separator" : undefined}
							>
								<td>
									<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
									{p.injury ? (
										<span
											className="badge bg-danger badge-injury ms-1"
											title={p.injury}
										>
											+
										</span>
									) : null}
								</td>
								<td>{p.pos}</td>
								{p.min > 0 ? (
									<>
										<td>{Math.round(p.min)}</td>
										<td>{p.pts}</td>
										<td>{p.orb + p.drb}</td>
										<td>{p.ast}</td>
										<td>{shooting(p.fg, p.fga)}</td>
										<td>{shooting(p.tp, p.tpa)}</td>
										<td>{shooting(p.ft, p.fta)}</td>
										<td>{p.orb}</td>
										<td>{p.tov}</td>
										<td>{p.stl}</td>
										<td>{p.blk}</td>
										<td>{p.pf}</td>
									</>
								) : (
									<td colSpan={12} className="text-body-secondary">
										{p.injury ? "Injured" : "DNP"}
									</td>
								)}
							</tr>
						))}
					</tbody>
					<tfoot>
						<tr>
							<th>Total</th>
							<th />
							<th />
							<th>{t.pts}</th>
							<th>{t.orb + t.drb}</th>
							<th>{t.ast}</th>
							<th>{shooting(t.fg, t.fga)}</th>
							<th>{shooting(t.tp, t.tpa)}</th>
							<th>{shooting(t.ft, t.fta)}</th>
							<th>{t.orb}</th>
							<th>{t.tov}</th>
							<th>{t.stl}</th>
							<th>{t.blk}</th>
							<th>{t.pf}</th>
						</tr>
						<tr>
							<th />
							<th />
							<th />
							<th />
							<th />
							<th />
							<th>{helpers.roundStat((100 * t.fg) / (t.fga || 1), "fgp")}%</th>
							<th>{helpers.roundStat((100 * t.tp) / (t.tpa || 1), "tpp")}%</th>
							<th>{helpers.roundStat((100 * t.ft) / (t.fta || 1), "ftp")}%</th>
							<th />
							<th />
							<th />
							<th />
							<th />
						</tr>
					</tfoot>
				</table>
			</ResponsiveTableWrapper>
		</>
	);
};

const CollegeGame = ({ game }: View<"collegeGame">) => {
	const [home, away] = game ? game.teams : [];
	useTitleBar({
		title: "Box Score",
		titleLong:
			home && away
				? `Box Score » ${away.region} ${game!.neutralSite ? "vs." : "at"} ${home.region}`
				: undefined,
	});

	if (!game || !home || !away) {
		return <p>This box score isn't kept any more.</p>;
	}

	const numPeriods = Math.max(home.ptsQtrs.length, away.ptsQtrs.length);
	const periodLabel = (i: number) =>
		i < 2 ? String(i + 1) : `OT${i > 2 ? i - 1 : ""}`;
	const kindText = KIND_TEXT[game.kind];

	// Away first, home second, as a scoreboard reads.
	const order = [away, home];

	return (
		<>
			<p>
				{formatGameDate(game.date, "shortWithYear")}
				{game.neutralSite ? " · Neutral site" : null}
				{kindText ? ` · ${kindText}` : null}
			</p>
			<ResponsiveTableWrapper className="mb-3">
				<table className="table table-borderless table-sm table-nonfluid text-center mb-0">
					<thead>
						<tr>
							<th />
							{Array.from({ length: numPeriods }, (_, i) => (
								<th key={i}>{periodLabel(i)}</th>
							))}
							<th>T</th>
						</tr>
					</thead>
					<tbody>
						{order.map((t) => {
							const won = t.pts > (t === home ? away : home).pts;
							return (
								<tr key={t.sid} className="fs-5">
									<td className="text-start pe-3">
										{t.rank !== undefined ? (
											<span className="text-body-secondary me-1 fs-6">
												{t.rank}
											</span>
										) : null}
										<a href={schoolUrl(t, game.season)}>
											<span className="d-none d-sm-inline">{t.region}</span>
											<span className="d-sm-none">{t.abbrev}</span>
										</a>
									</td>
									{t.ptsQtrs.map((pts, i) => (
										<td key={i}>{pts}</td>
									))}
									<td className={won ? "fw-bold" : undefined}>{t.pts}</td>
								</tr>
							);
						})}
					</tbody>
				</table>
			</ResponsiveTableWrapper>
			{order.map((t) => (
				<TeamBox key={t.sid} t={t} season={game.season} />
			))}
		</>
	);
};

export default CollegeGame;
