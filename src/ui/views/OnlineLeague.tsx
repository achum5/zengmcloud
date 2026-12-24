import { useEffect, useEffectEvent, useState } from "react";
import { firebaseConfig } from "../../common/firebaseConfig.ts";
import { inviteLink } from "../../common/leagueInvite.ts";
import { isInTheGame, type MpRoom } from "../../common/onlineLeague.ts";
import { orderBy } from "../../common/utils.ts";
import { CopyableText } from "../components/CopyableText.tsx";
import { DiscordWebhook } from "../components/DiscordWebhook.tsx";
import { HelpPopover } from "../components/HelpPopover.tsx";
import { Rewind } from "../components/LeagueSaves.tsx";
import {
	CommissionerLinkHelp,
	LeagueLinkHelp,
	YourLinkHelp,
} from "../components/MultiplayerHelp.tsx";
import { MultiplayerAdvanced } from "../components/MultiplayerAdvanced.tsx";
import { PhoneNotifications } from "../components/PhoneNotifications.tsx";
import { ProgressBarText } from "../components/ProgressBarText.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { ServerField } from "../components/ServerField.tsx";
import { SimHereButton } from "../components/SimHereButton.tsx";
import { TeamLogoInline } from "../components/TeamLogoInline.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import {
	autoReconnectSync,
	clearStoredSync,
	getStoredSync,
	newOnlineLeague,
	setStoredSync,
	useStoredSync,
} from "../util/autoReconnectSync.ts";
import { confirm } from "../util/confirm.tsx";
import { getLeagueHome } from "../util/leagueHome.ts";
import { useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { relativeTime } from "../util/relativeTime.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";

const run = async (action: () => Promise<unknown>) => {
	try {
		await action();
	} catch (error) {
		showNotification({ type: "error", text: error.message, persistent: true });
	}
};

const YourName = () => {
	const [name, setName] = useState("");
	const [placeholder, setPlaceholder] = useState("");

	useEffect(() => {
		void (async () => {
			const { stored, effective } = await toWorker(
				"main",
				"getSyncDeviceName",
				undefined,
			);
			setName(stored);
			setPlaceholder(effective);
		})();
	}, []);

	return (
		<div className="mb-3">
			<label className="form-label" htmlFor="online-name">
				Your name
			</label>
			<input
				id="online-name"
				className="form-control"
				type="text"
				maxLength={40}
				autoComplete="nickname"
				placeholder={placeholder}
				value={name}
				onChange={(event) => {
					setName(event.target.value);
				}}
				onBlur={() => {
					void toWorker("main", "setSyncDeviceName", name);
				}}
			/>
		</div>
	);
};

// A single player league, made one for friends as it is.
const MakeOnline = ({ lid }: { lid: number }) => {
	const [home, setHome] = useState(getLeagueHome);

	return (
		<>
			<ServerField home={home} setHome={setHome} />
			<YourName />
			<button
				type="button"
				className="btn btn-primary mb-3"
				disabled={!home}
				onClick={() => {
					setStoredSync(lid, newOnlineLeague(home!));
					void autoReconnectSync(lid);
				}}
			>
				Make this league multiplayer
			</button>
		</>
	);
};

// `automatic`: made without asking, as a league in a project of its owner's is
// of no use without it. `starting`: its server isn't up yet.
const LeagueLink = ({
	mpRoom,
	link,
	automatic,
	starting,
	hasServer,
}: {
	mpRoom: MpRoom;
	link: string;
	automatic: boolean;
	starting: boolean;
	hasServer: boolean;
}) => {
	const [asked, setAsked] = useState(automatic);
	const missing = mpRoom.copy === undefined;

	useEffect(() => {
		if (missing && asked) {
			void toWorker("main", "readyForLink", undefined);
		}
	}, [missing, asked]);

	if (!missing && !starting) {
		return (
			<CopyableText
				className="mb-3"
				help={<LeagueLinkHelp hasServer={hasServer} />}
				label="League link"
				value={link}
				description={
					hasServer
						? "Anyone can open this link to join your league."
						: "Anyone can open this link to join your league. To play on another device, open it there and pick your own team."
				}
			/>
		);
	}

	return (
		<div className="mb-3">
			<div className="form-label">League link</div>
			{asked ? (
				<ProgressBarText
					text={missing ? "Uploading league..." : "Starting server..."}
					percent={missing ? Math.round(100 * (mpRoom.copying ?? 0)) : 100}
				/>
			) : (
				<button
					type="button"
					className="btn btn-secondary"
					onClick={() => {
						setAsked(true);
					}}
				>
					Create link
				</button>
			)}
		</div>
	);
};

const Gms = ({ mpRoom, owner }: { mpRoom: MpRoom; owner: boolean }) => {
	const { mpCommissioner, teamInfoCache, userTid } = useLocal([
		"mpCommissioner",
		"teamInfoCache",
		"userTid",
	]);
	const canRemove = owner || mpCommissioner;

	const teams = orderBy(
		teamInfoCache
			.map((t, tid) => ({ ...t, tid, gm: mpRoom.gms[tid]?.name ?? "" }))
			.filter((t) => !t.disabled),
		["region", "name"],
	);
	const playing = teams.filter((t) => t.gm !== "");
	const free = teams.filter((t) => t.gm === "");
	const teamless = !playing.some((t) => t.tid === userTid);

	return (
		<>
			<ResponsiveTableWrapper nonfluid>
				<table className="table table-striped table-borderless table-sm align-middle">
					<thead>
						<tr>
							<th>GM</th>
							<th>Team</th>
							<th>Online</th>
							{canRemove ? <th /> : null}
						</tr>
					</thead>
					<tbody>
						{playing.map((t) => {
							const seen = mpRoom.seen[t.tid];
							const you = t.tid === userTid;
							return (
								<tr key={t.tid} className={you ? "table-info" : undefined}>
									<td>{t.gm}</td>
									<td>
										<div className="d-flex align-items-center gap-1">
											<TeamLogoInline
												imgURL={t.imgURL}
												imgURLSmall={t.imgURLSmall}
												includePlaceholderIfNoLogo
											/>
											<div>
												<span className="d-none d-sm-inline">{t.region} </span>
												{t.name}
											</div>
										</div>
									</td>
									<td>
										{you || isInTheGame(seen, mpRoom.at)
											? "Now"
											: seen === undefined
												? null
												: relativeTime(new Date(seen))}
									</td>
									{canRemove ? (
										<td>
											{you ? null : (
												<button
													type="button"
													className="btn btn-light-bordered btn-xs"
													onClick={async () => {
														const proceed = await confirm(
															`Remove ${t.gm} as GM of the ${t.region} ${t.name}?`,
															{ okText: "Remove GM" },
														);
														if (proceed) {
															await run(() =>
																toWorker("main", "letGoOfTeam", t.tid),
															);
														}
													}}
												>
													Remove
												</button>
											)}
										</td>
									) : null}
								</tr>
							);
						})}
					</tbody>
				</table>
			</ResponsiveTableWrapper>
			{teamless ? (
				<div className="mb-3">
					<label className="form-label" htmlFor="online-team">
						Pick your team
					</label>
					<select
						id="online-team"
						className="form-select"
						value=""
						onChange={(event) => {
							const tid = Number.parseInt(event.target.value);
							void run(() => toWorker("main", "takeTeam", tid));
						}}
					>
						<option value="" disabled />
						{free.map((t) => (
							<option key={t.tid} value={t.tid}>
								{t.region} {t.name}
							</option>
						))}
					</select>
				</div>
			) : null}
		</>
	);
};

// (Not in a league with a server, which is the only one that ever is.)
const Simming = () => {
	const { mpSyncHostName, mpSyncIsHost, mpSyncServer } = useLocal([
		"mpSyncHostName",
		"mpSyncIsHost",
		"mpSyncServer",
	]);
	if (mpSyncServer) {
		return null;
	}
	return (
		<div className="mb-3">
			<div className="form-label">
				In charge of simming
				<HelpPopover className="ms-1" title="In charge of simming">
					One person at a time plays the games, and everybody gets the results.
					Anybody can take over with the "Sim here" button.
				</HelpPopover>
			</div>
			<b className="me-2">
				{mpSyncIsHost ? "You" : (mpSyncHostName ?? "Nobody")}
			</b>
			<SimHereButton />
		</div>
	);
};

// The league went on without this device for longer than its changes are kept:
// it takes the league's copy again, and goes on from there.
const GetAgain = ({ lid }: { lid: number }) => {
	const { mpDownloading } = useLocal(["mpDownloading"]);
	const [failed, setFailed] = useState(false);

	const get = async () => {
		const stored = getStoredSync(lid);
		if (!stored) {
			return;
		}
		setFailed(false);
		try {
			const now = await toWorker("main", "getLeagueAgain", {
				code: stored.code,
				config: stored.firebaseConfig,
			});
			setStoredSync(now, { ...stored, pendingJoin: true });
			clearStoredSync(lid);
			await realtimeUpdate([], `/l/${now}`, { otherLeague: true });
			await toWorker("main", "removeLeague", lid);
		} catch (error) {
			setFailed(true);
			showNotification({
				type: "error",
				text: `Couldn't get the league: ${error.message}`,
			});
		}
	};

	const getAtOnce = useEffectEvent(get);
	useEffect(() => {
		void getAtOnce();
	}, []);

	return failed ? (
		<button type="button" className="btn btn-primary" onClick={get}>
			Try again
		</button>
	) : (
		<ProgressBarText
			text="Downloading league..."
			percent={Math.round(100 * (mpDownloading ?? 0))}
		/>
	);
};

const OnlineLeague = () => {
	useTitleBar({ title: "Multiplayer" });
	const {
		lid,
		mpCommissioner,
		mpRoom,
		mpSyncActive,
		mpSyncReconnecting,
		mpSyncServer,
		userTid,
	} = useLocal([
		"lid",
		"mpCommissioner",
		"mpRoom",
		"mpSyncActive",
		"mpSyncReconnecting",
		"mpSyncServer",
		"userTid",
	]);
	const [advanced, setAdvanced] = useState(false);
	useEffect(() => {
		void toWorker("main", "whoIsHere", undefined);
	}, []);
	const stored = useStoredSync(lid);
	const starting = stored?.server !== undefined && !mpCommissioner;
	useEffect(() => {
		if (lid !== undefined && stored?.server && mpCommissioner) {
			// (It's up, and has the league.)
			setStoredSync(lid, { ...stored, server: undefined });
		}
	}, [lid, stored, mpCommissioner]);
	if (lid === undefined) {
		return null;
	}

	const ownHome =
		stored?.firebaseConfig !== undefined &&
		stored.firebaseConfig.projectId !== firebaseConfig.projectId;
	const online = mpSyncActive || mpSyncReconnecting || stored !== undefined;

	let content;
	if (!online) {
		content = <MakeOnline lid={lid} />;
	} else if (mpRoom?.tooFarBehind) {
		return (
			<div style={{ maxWidth: 500 }}>
				<GetAgain lid={lid} />
			</div>
		);
	} else if (!mpRoom || !stored) {
		content = <p>Connecting...</p>;
	} else {
		const invite = {
			code: stored.code,
			config: ownHome ? stored.firebaseConfig : undefined,
		};
		const { commissionerKey, teamKey } = stored;
		// (Its GMs aren't known yet, not even you.)
		const goingOnline = starting || (ownHome && mpRoom.copy === undefined);
		content = (
			<>
				<LeagueLink
					mpRoom={mpRoom}
					link={inviteLink(location.origin, invite)}
					automatic={ownHome}
					starting={starting}
					hasServer={mpSyncServer}
				/>
				{mpSyncServer && !starting && teamKey && mpRoom.gms[userTid]?.name ? (
					<CopyableText
						className="mb-3"
						help={<YourLinkHelp />}
						label="Your link"
						value={inviteLink(location.origin, {
							...invite,
							commissionerKey,
							teamKey,
						})}
						description="Open this on your other devices. Anyone who has it can run your team."
					/>
				) : null}
				{mpCommissioner && commissionerKey ? (
					<CopyableText
						className="mb-3"
						help={<CommissionerLinkHelp />}
						label="Commissioner link"
						value={inviteLink(location.origin, { ...invite, commissionerKey })}
						description="Anyone who opens this link becomes a commissioner."
					/>
				) : null}
				{goingOnline ? null : (
					<>
						<Gms mpRoom={mpRoom} owner={stored.isHost} />
						<Simming />
						{mpRoom.saves ? <Rewind {...mpRoom.saves} /> : null}
					</>
				)}
				<YourName />
				{/* (A server's own news doesn't get to Discord.) */}
				{goingOnline || mpSyncServer ? null : <DiscordWebhook />}
				{ownHome ? null : <PhoneNotifications />}
			</>
		);
	}

	return (
		<>
			<div style={{ maxWidth: 500 }}>{content}</div>
			<button
				type="button"
				className="btn btn-link p-0 mb-3"
				aria-expanded={advanced}
				onClick={() => {
					setAdvanced(!advanced);
				}}
			>
				{advanced ? "Hide advanced" : "Advanced"}
			</button>
			{advanced ? <MultiplayerAdvanced /> : null}
		</>
	);
};

export default OnlineLeague;
