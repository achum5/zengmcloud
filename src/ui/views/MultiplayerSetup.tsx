import { useEffect, useState } from "react";
import { Dropdown } from "react-bootstrap";
import { PHASE_TEXT } from "../../common/constants.ts";
import { inviteLink } from "../../common/leagueInvite.ts";
import type {
	BillPart,
	LeagueOnServer,
	OwnersServer,
	ServerBill,
} from "../../common/leagueServer.ts";
import { orderBy } from "../../common/utils.ts";
import { MonthHelp } from "../components/MultiplayerHelp.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { ServerField, SetupCommand } from "../components/ServerField.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { confirm } from "../util/confirm.tsx";
import { copyToClipboard } from "../util/copyToClipboard.ts";
import { helpers } from "../util/helpers.ts";
import {
	askOwnServer,
	endOnOwnServer,
	findLeagueHome,
	getLeagueHome,
	nameOfHome,
	setLeagueHome,
	type LeagueHome,
} from "../util/leagueHome.ts";
import { setNextLeagueOnline } from "../util/nextLeagueOnline.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { relativeTime } from "../util/relativeTime.ts";
import { showNotification } from "../util/showNotification.ts";

const dollars = (cost: number) => `$${cost.toFixed(2)}`;

const PARTS = [
	["Server", "server"],
	["Database", "database"],
	["Saved files", "files"],
] as const;

const freeUsedText = ({ freeUsed }: BillPart) =>
	freeUsed === undefined
		? "None free"
		: freeUsed > 0 && freeUsed < 0.01
			? "<1%"
			: `${Math.round(100 * freeUsed)}%`;

const ThisMonth = ({ bill }: { bill: ServerBill }) => (
	<ResponsiveTableWrapper nonfluid>
		<table className="table table-striped table-borderless table-sm">
			<thead>
				<tr>
					<th>
						This month
						<MonthHelp />
					</th>
					<th className="text-end">Free part used</th>
					<th className="text-end">Cost</th>
				</tr>
			</thead>
			<tbody>
				{PARTS.map(([name, key]) => (
					<tr key={key}>
						<td>{name}</td>
						<td className="text-end">{freeUsedText(bill[key])}</td>
						<td className="text-end">{dollars(bill[key].cost)}</td>
					</tr>
				))}
			</tbody>
			<tfoot>
				<tr>
					<th>Total</th>
					<th />
					<th className="text-end">
						{dollars(helpers.sum(PARTS.map(([, key]) => bill[key].cost)))}
					</th>
				</tr>
				<tr>
					<td>Limit</td>
					<td />
					<td className="text-end">{dollars(bill.limit)}</td>
				</tr>
			</tfoot>
		</table>
	</ResponsiveTableWrapper>
);

const GMS_SHOWN = 3;
const gmsText = (gms: string[]) =>
	gms.length > GMS_SHOWN + 1
		? `${gms.slice(0, GMS_SHOWN).join(", ")} +${gms.length - GMS_SHOWN}`
		: gms.join(", ");

const Leagues = ({
	home,
	leagues,
	onDeleted,
}: {
	home: LeagueHome;
	leagues: LeagueOnServer[];
	onDeleted: (code: string) => void;
}) => {
	const [deleting, setDeleting] = useState<string | undefined>();

	const deleteLeague = async (code: string, name: string) => {
		const proceed = await confirm(
			`Delete "${name}" from your server? It stops being multiplayer. Everyone keeps their own local copy of the league.`,
			{ okText: "Delete league" },
		);
		if (!proceed) {
			return;
		}
		setDeleting(code);
		try {
			await endOnOwnServer(home, code);
			onDeleted(code);
		} catch {
			showNotification({
				type: "error",
				text: "Your server isn't answering. Try again in a few minutes.",
			});
		}
		setDeleting(undefined);
	};

	return (
		<ResponsiveTableWrapper nonfluid>
			<table className="table table-striped table-borderless table-sm align-middle">
				<thead>
					<tr>
						<th>League</th>
						<th>Last played</th>
						<th />
					</tr>
				</thead>
				<tbody>
					{orderBy(leagues, [({ at }) => at ?? 0], ["desc"]).map(
						({ code, about, gms, at, autoPlay }) => {
							const name = about?.name || code;
							const link = inviteLink(location.origin, {
								code,
								config: home.config,
							});
							return (
								<tr key={code}>
									<td className="text-wrap">
										<a href={link}>{name}</a>
										<div className="text-body-secondary small">
											{[
												about
													? `${about.season} ${PHASE_TEXT[about.phase as unknown as keyof typeof PHASE_TEXT]}`
													: undefined,
												autoPlay ? "auto play" : undefined,
											]
												.filter((text) => text !== undefined)
												.join(", ")}
										</div>
										<div
											className="text-body-secondary small"
											title={gms.join(", ")}
										>
											{gmsText(gms)}
										</div>
									</td>
									<td>
										{at === undefined ? null : relativeTime(new Date(at))}
									</td>
									<td>
										<Dropdown
											style={{ position: "static" }}
											className={window.mobile ? "dropdown-mobile" : undefined}
										>
											<Dropdown.Toggle
												bsPrefix="no-caret"
												id={`server-league-${code}`}
												disabled={deleting !== undefined}
												title="Actions"
												aria-label="Actions"
												variant="link"
												className="p-0 border-0"
											>
												<span className="glyphicon glyphicon-option-vertical text-body-secondary p-2" />
											</Dropdown.Toggle>
											<Dropdown.Menu>
												<Dropdown.Item
													onClick={async () => {
														if (await copyToClipboard(link)) {
															showNotification({
																type: "info",
																text: "League link copied.",
															});
														}
													}}
												>
													Copy league link
												</Dropdown.Item>
												<Dropdown.Item onClick={() => deleteLeague(code, name)}>
													Delete
												</Dropdown.Item>
											</Dropdown.Menu>
										</Dropdown>
									</td>
								</tr>
							);
						},
					)}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	);
};

const OnServer = ({ home }: { home: LeagueHome }) => {
	const [its, setIts] = useState<OwnersServer | undefined>();
	const [failed, setFailed] = useState(false);
	useEffect(() => {
		askOwnServer(home).then(setIts, () => {
			setFailed(true);
		});
	}, [home]);

	const { projectId } = home.config;
	return (
		<>
			{its ? (
				<>
					{its.bill ? (
						<ThisMonth bill={its.bill} />
					) : (
						<div style={{ maxWidth: 500 }}>
							<p>Run the setup command again to see what your server costs.</p>
							<SetupCommand />
						</div>
					)}
					{its.leagues.length > 0 ? (
						<Leagues
							home={home}
							leagues={its.leagues}
							onDeleted={(code) => {
								setIts({
									...its,
									leagues: its.leagues.filter((league) => league.code !== code),
								});
							}}
						/>
					) : (
						<p>No leagues on your server.</p>
					)}
				</>
			) : (
				<p>
					{failed
						? "Your server isn't answering. If it reached its limit, it comes back by itself."
						: "Loading..."}
				</p>
			)}
			<div className="d-flex flex-wrap gap-2">
				<a
					className="btn btn-light-bordered"
					href={`https://console.cloud.google.com/billing/linkedaccount?project=${projectId}`}
					target="_blank"
					rel="noopener noreferrer"
				>
					Google bill
				</a>
				<a
					className="btn btn-light-bordered"
					href={`https://console.cloud.google.com/iam-admin/settings?project=${projectId}`}
					target="_blank"
					rel="noopener noreferrer"
				>
					Delete server
				</a>
			</div>
		</>
	);
};

// The server of whoever's device this is: what is on it and what it costs.
const OwnServer = () => {
	const [home, setHome] = useState(getLeagueHome);

	return (
		<>
			<div style={{ maxWidth: 500 }}>
				<ServerField home={home} setHome={setHome} linked={false} />
			</div>
			{home ? <OnServer key={nameOfHome(home)} home={home} /> : null}
		</>
	);
};

// Where the link multiplayer_setup.py ends with comes back to the game.
const FromSetup = () => {
	const [problem, setProblem] = useState<string | undefined>();
	useEffect(() => {
		void (async () => {
			try {
				const home = await findLeagueHome(location.hash);
				if (home) {
					setLeagueHome(home);
					setNextLeagueOnline(true);
					void realtimeUpdate([], "/new_league", undefined, true);
				} else {
					setProblem(
						"This link is incomplete. Please copy all of it from Google Cloud Shell and try again.",
					);
				}
			} catch {
				setProblem("Couldn't reach Google. Please reload to try again.");
			}
		})();
	}, []);

	return <>{problem ?? "Redirecting..."}</>;
};

const MultiplayerSetup = () => {
	useTitleBar({ title: "Multiplayer Server" });
	const [fromSetup] = useState(() => location.hash !== "");

	return fromSetup ? <FromSetup /> : <OwnServer />;
};

export default MultiplayerSetup;
