import clsx from "clsx";
import { useEffect, useEffectEvent, useState } from "react";
import { firebaseConfig } from "../../common/firebaseConfig.ts";
import { inviteLink, newLeagueCode } from "../../common/leagueInvite.ts";
import { isInTheGame } from "../../common/onlineLeague.ts";
import { orderBy } from "../../common/utils.ts";
import { CopyableText } from "../components/CopyableText.tsx";
import { LeagueHomeSetup } from "../components/LeagueHomeSetup.tsx";
import { PhoneNotifications } from "../components/PhoneNotifications.tsx";
import { ProgressLine } from "../components/ProgressLine.tsx";
import { SimHereButton } from "../components/SimHereButton.tsx";
import { TeamLogoInline } from "../components/TeamLogoInline.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import {
	autoReconnectSync,
	clearStoredSync,
	getStoredSync,
	setStoredSync,
} from "../util/autoReconnectSync.ts";
import { confirm } from "../util/confirm.tsx";
import { getLeagueHome } from "../util/leagueHome.ts";
import { useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { relativeTime } from "../util/relativeTime.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";
import { MultiplayerAdvanced } from "../components/MultiplayerAdvanced.tsx";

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

	if (!home) {
		return <LeagueHomeSetup onReady={setHome} />;
	}

	return (
		<>
			<YourName />
			<button
				type="button"
				className="btn btn-success"
				onClick={() => {
					setStoredSync(lid, {
						code: newLeagueCode(),
						isHost: true,
						pendingJoin: true,
						firebaseConfig: home,
					});
					void autoReconnectSync(lid);
				}}
			>
				Make this league multiplayer
			</button>
		</>
	);
};

const Invite = ({ link, ownHome }: { link: string; ownHome: boolean }) => {
	const { mpRoom } = useLocal(["mpRoom"]);
	const there = mpRoom?.copy !== undefined;
	const [asked, setAsked] = useState(ownHome);
	const missing = mpRoom !== undefined && !there;

	useEffect(() => {
		if (missing && asked) {
			void toWorker("main", "readyForLink", undefined);
		}
	}, [missing, asked]);

	return (
		<div className="mb-4">
			<h2 className="fs-4">Invite friends</h2>
			{there ? (
				<>
					<CopyableText
						label="They open this link and tap a team"
						value={link}
					/>
					{"share" in navigator ? (
						<button
							type="button"
							className="btn btn-primary mt-2 d-sm-none"
							onClick={() => {
								navigator.share({ url: link }).catch(() => {});
							}}
						>
							Send the link
						</button>
					) : null}
				</>
			) : !asked ? (
				<button
					type="button"
					className="btn btn-secondary"
					onClick={() => {
						setAsked(true);
					}}
				>
					Make a link
				</button>
			) : (
				<ProgressLine
					text="Putting the league online. Keep the game open."
					done={mpRoom?.copying ?? 0}
				/>
			)}
		</div>
	);
};

// `commissionerLink`: whoever opens it is a commissioner too.
const Gms = ({
	owner,
	commissionerLink,
}: {
	owner: boolean;
	commissionerLink: string | undefined;
}) => {
	const {
		mpCommissioner,
		mpRoom,
		mpSyncHostName,
		mpSyncIsHost,
		mpSyncServer,
		teamInfoCache,
		userTid,
	} = useLocal([
		"mpCommissioner",
		"mpRoom",
		"mpSyncHostName",
		"mpSyncIsHost",
		"mpSyncServer",
		"teamInfoCache",
		"userTid",
	]);
	if (!mpRoom) {
		return null;
	}
	const mine = owner || mpCommissioner;

	const teams = orderBy(
		teamInfoCache
			.map((t, tid) => ({ ...t, tid, gm: mpRoom.gms[tid]?.name ?? "" }))
			.filter((t) => !t.disabled),
		["region", "name"],
	);
	const playing = teams.filter((t) => t.gm !== "");
	const free = teams.filter((t) => t.gm === "");
	const teamless = free.some((t) => t.tid === userTid);

	return (
		<div className="mb-4">
			<h2 className="fs-4">GMs</h2>
			<ul className="list-group">
				{playing.map((t) => {
					const seen = mpRoom.seen[t.tid];
					const you = t.tid === userTid;
					return (
						<li
							key={t.tid}
							className="list-group-item d-flex align-items-center py-2"
						>
							<TeamLogoInline
								imgURL={t.imgURL}
								imgURLSmall={t.imgURLSmall}
								size={32}
								className="me-2 flex-shrink-0"
								includePlaceholderIfNoLogo
							/>
							<div>
								<div>
									{t.gm}
									{you ? (
										<span className="text-body-secondary"> (you)</span>
									) : null}
								</div>
								<div className="text-body-secondary small">
									{t.region} {t.name}
								</div>
							</div>
							<div className="ms-auto ps-2 text-end small">
								{you || isInTheGame(seen, mpRoom.at) ? (
									<span className="text-success">In the game</span>
								) : seen === undefined ? null : (
									<span className="text-body-secondary">
										{relativeTime(new Date(seen))}
									</span>
								)}
								{mine && !you ? (
									<div>
										<button
											type="button"
											className="btn btn-link btn-sm p-0"
											onClick={async () => {
												const sure = await confirm(
													`Take the ${t.name} from ${t.gm}? The computer runs them until somebody else picks them.`,
													{ okText: "Take the team" },
												);
												if (sure) {
													await run(() =>
														toWorker("main", "letGoOfTeam", t.tid),
													);
												}
											}}
										>
											Take team
										</button>
									</div>
								) : null}
							</div>
						</li>
					);
				})}
			</ul>
			<div className="text-body-secondary mt-2">
				{free.length === 1 ? "1 team is" : `${free.length} teams are`} free.
			</div>
			{teamless ? (
				<div className="mt-3">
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
						<option value="" />
						{free.map((t) => (
							<option key={t.tid} value={t.tid}>
								{t.region} {t.name}
							</option>
						))}
					</select>
				</div>
			) : null}
			<div className="mt-3 d-flex align-items-center flex-wrap gap-2">
				<span>
					{mpSyncIsHost && !mpSyncServer
						? "You're in charge of simming."
						: mpSyncHostName
							? `${mpSyncHostName} is in charge of simming.`
							: "Nobody is in charge of simming."}
				</span>
				<SimHereButton />
			</div>
			{mpCommissioner ? (
				<div className="mt-3">
					<div className="mb-2">You're the commissioner.</div>
					{commissionerLink ? (
						<CopyableText
							label="Whoever opens this link is one too"
							value={commissionerLink}
						/>
					) : null}
				</div>
			) : null}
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
		<ProgressLine
			text="A lot has happened since you were here. Getting the league"
			done={mpDownloading ?? 0}
		/>
	);
};

const OnlineLeague = () => {
	useTitleBar({ title: "Multiplayer" });
	const { lid, mpRoom, mpSyncActive, mpSyncReconnecting } = useLocal([
		"lid",
		"mpRoom",
		"mpSyncActive",
		"mpSyncReconnecting",
	]);
	const [advanced, setAdvanced] = useState(false);
	useEffect(() => {
		void toWorker("main", "whoIsHere", undefined);
	}, []);
	if (lid === undefined) {
		return null;
	}

	const stored = getStoredSync(lid);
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
		content = (
			<p className="text-body-secondary">
				<span className="spinner-border spinner-border-sm me-2" aria-hidden />
				Connecting…
			</p>
		);
	} else {
		const invite = {
			code: stored.code,
			config: ownHome ? stored.firebaseConfig : undefined,
		};
		const { commissionerKey } = stored;
		content = (
			<>
				<Invite link={inviteLink(location.origin, invite)} ownHome={ownHome} />
				<Gms
					owner={stored.isHost}
					commissionerLink={
						commissionerKey &&
						inviteLink(location.origin, { ...invite, commissionerKey })
					}
				/>
				<YourName />
				{ownHome ? null : <PhoneNotifications />}
			</>
		);
	}

	return (
		<>
			<div style={{ maxWidth: 500 }}>{content}</div>
			<button
				type="button"
				className={clsx("btn btn-link p-0 mt-3", { "mb-3": advanced })}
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
