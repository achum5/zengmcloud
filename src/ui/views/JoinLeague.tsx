import { useEffect, useEffectEvent, useState } from "react";
import { PHASE_TEXT } from "../../common/constants.ts";
import { readInvite, type LeagueInvite } from "../../common/leagueInvite.ts";
import type { LeagueAtDoor, OnlineTeam } from "../../common/onlineLeague.ts";
import { orderBy } from "../../common/utils.ts";
import { ProgressLine } from "../components/ProgressLine.tsx";
import { TeamLogoInline } from "../components/TeamLogoInline.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { getStoredSync, setStoredSync } from "../util/autoReconnectSync.ts";
import { confirm } from "../util/confirm.tsx";
import { useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";

// With nothing to download yet, how often it's looked for.
const LOOK_AGAIN_MS = 5_000;

// The league behind a link when it's on this device already: its link opens it.
const findHere = async (code: string) => {
	const leagues = await toWorker("main", "getLeagues", undefined);
	return leagues.find(({ lid }) => getStoredSync(lid)?.code === code)?.lid;
};

const PasteLink = ({
	onInvite,
}: {
	onInvite: (invite: LeagueInvite) => void;
}) => {
	const [text, setText] = useState("");
	const [wrong, setWrong] = useState(false);

	return (
		<form
			onSubmit={(event) => {
				event.preventDefault();
				const invite = readInvite(text);
				if (invite) {
					onInvite(invite);
				} else {
					setWrong(true);
				}
			}}
		>
			<label className="form-label" htmlFor="join-link">
				Your league's link
			</label>
			<div className="input-group">
				<input
					id="join-link"
					className={`form-control${wrong ? " is-invalid" : ""}`}
					type="text"
					autoCapitalize="off"
					autoComplete="off"
					spellCheck={false}
					value={text}
					onChange={(event) => {
						setText(event.target.value);
						setWrong(false);
					}}
				/>
				<button
					className="btn btn-primary"
					type="submit"
					disabled={text.trim() === ""}
				>
					Next
				</button>
				{wrong ? (
					<div className="invalid-feedback">
						That isn't a league's link. Ask your friend to send it again.
					</div>
				) : null}
			</div>
		</form>
	);
};

const TeamRow = ({
	team,
	gm,
	onPick,
}: {
	team: OnlineTeam;
	gm: string | undefined;
	onPick: () => void;
}) => (
	<button
		type="button"
		className="list-group-item list-group-item-action d-flex align-items-center py-2"
		onClick={onPick}
	>
		<TeamLogoInline
			imgURL={team.imgURL}
			size={32}
			className="me-2 flex-shrink-0"
			includePlaceholderIfNoLogo
		/>
		<span className={gm ? "text-body-secondary" : undefined}>
			{team.region} {team.name}
		</span>
		{gm ? (
			<span className="ms-auto ps-2 text-body-secondary text-end">{gm}</span>
		) : null}
	</button>
);

type Door = NonNullable<Awaited<ReturnType<typeof lookIn>>>;
const lookIn = (invite: LeagueInvite, ask: boolean) =>
	toWorker("main", "lookInLeague", { ...invite, ask });

const PickTeam = ({
	invite,
	about,
	gms,
	onTaken,
}: {
	invite: LeagueInvite;
	about: NonNullable<LeagueAtDoor["about"]>;
	gms: LeagueAtDoor["gms"];
	onTaken: () => void;
}) => {
	const { mpDownloading } = useLocal(["mpDownloading"]);
	const [name, setName] = useState("");
	const [joining, setJoining] = useState<OnlineTeam | undefined>();

	useEffect(() => {
		void (async () => {
			const { stored } = await toWorker("main", "getSyncDeviceName", undefined);
			setName((before) => before || stored);
		})();
	}, []);

	const join = async (team: OnlineTeam, gm: string | undefined) => {
		if (gm) {
			const itsMe = await confirm(`${gm} runs the ${team.name}. Is that you?`, {
				okText: "That's me",
			});
			if (!itsMe) {
				return;
			}
		} else if (name.trim() === "") {
			document.getElementById("join-name")?.focus();
			return;
		}
		setJoining(team);
		try {
			const myName = gm ?? name.trim();
			await toWorker("main", "setSyncDeviceName", myName);
			const result = await toWorker("main", "joinLeague", {
				...invite,
				tid: team.tid,
				name: myName,
				again: gm !== undefined,
			});
			if ("takenBy" in result) {
				showNotification({
					type: "info",
					text: `${result.takenBy} just took the ${team.name}.`,
				});
				setJoining(undefined);
				onTaken();
				return;
			}
			setStoredSync(result.lid, {
				code: invite.code,
				isHost: false,
				// Its first connect is the league's own room.
				pendingJoin: true,
				firebaseConfig: invite.config,
				commissionerKey: invite.commissionerKey,
			});
			await realtimeUpdate([], `/l/${result.lid}`);
		} catch (error) {
			showNotification({
				type: "error",
				text: `Couldn't get the league: ${error.message}`,
				persistent: true,
			});
			setJoining(undefined);
		}
	};

	if (joining) {
		return (
			<>
				<div className="d-flex align-items-center mb-3">
					<TeamLogoInline
						imgURL={joining.imgURL}
						size={64}
						className="me-3 flex-shrink-0"
					/>
					<div className="fs-4">
						{joining.region} {joining.name}
					</div>
				</div>
				<ProgressLine text="Getting the league" done={mpDownloading ?? 0} />
			</>
		);
	}

	const teams = orderBy(about.teams, ["region", "name"]);
	const free = teams.filter(({ tid }) => !gms[tid]?.name);
	const taken = teams.filter(({ tid }) => gms[tid]?.name);
	const list = (some: OnlineTeam[]) => (
		<div className="list-group mb-3">
			{some.map((team) => (
				<TeamRow
					key={team.tid}
					team={team}
					gm={gms[team.tid]?.name || undefined}
					onPick={() => join(team, gms[team.tid]?.name || undefined)}
				/>
			))}
		</div>
	);

	return (
		<>
			<div className="mb-3">
				<label className="form-label" htmlFor="join-name">
					Your name
				</label>
				<input
					id="join-name"
					className="form-control"
					type="text"
					maxLength={40}
					autoComplete="nickname"
					value={name}
					onChange={(event) => {
						setName(event.target.value);
					}}
				/>
			</div>
			{free.length > 0 ? (
				<>
					<h3 className="fs-5">Pick your team</h3>
					{list(free)}
				</>
			) : null}
			{taken.length > 0 ? (
				<>
					<h3 className="fs-5">Taken</h3>
					{list(taken)}
				</>
			) : null}
		</>
	);
};

// A league's link, opened: which league it is, its teams, and a tap on one of
// them to be its GM.
const JoinLeague = () => {
	const [invite, setInvite] = useState(() => readInvite(location.hash));
	const [door, setDoor] = useState<Door | "nothing" | undefined>();
	const [problem, setProblem] = useState<string | undefined>();

	// (Another link opened over this one is the same page with another #.)
	useEffect(() => {
		const changed = () => {
			setInvite(readInvite(location.hash));
			setDoor(undefined);
		};
		window.addEventListener("hashchange", changed);
		return () => {
			window.removeEventListener("hashchange", changed);
		};
	}, []);

	const about = typeof door === "object" ? door.about : undefined;
	useTitleBar({ title: about?.name ?? "Join a league", hideNewWindow: true });

	const waiting =
		invite !== undefined &&
		(door === undefined ||
			(typeof door === "object" &&
				(door.download === "none" || door.about === undefined)));

	const look = useEffectEvent(async () => {
		if (!invite) {
			return;
		}
		try {
			const here = await findHere(invite.code);
			if (here !== undefined) {
				const { commissionerKey } = invite;
				if (commissionerKey) {
					const stored = getStoredSync(here)!;
					setStoredSync(here, { ...stored, commissionerKey });
				}
				await realtimeUpdate([], `/l/${here}`, undefined, true);
				return;
			}
			setDoor((await lookIn(invite, door === undefined)) ?? "nothing");
			setProblem(undefined);
		} catch (error) {
			setProblem(error.message);
		}
	});

	useEffect(() => {
		if (!waiting) {
			return;
		}
		void look();
		const timer = setInterval(() => {
			void look();
		}, LOOK_AGAIN_MS);
		return () => {
			clearInterval(timer);
		};
	}, [waiting, invite]);

	let content;
	if (!invite) {
		content = <PasteLink onInvite={setInvite} />;
	} else if (door === "nothing") {
		content = (
			<p>
				There's no league here any more. Ask your friend for its link again.
			</p>
		);
	} else if (!door) {
		content = problem ? (
			<p className="text-danger">Couldn't reach the league: {problem}</p>
		) : (
			<p className="text-body-secondary">Looking for the league…</p>
		);
	} else {
		content = (
			<>
				{about ? (
					<p className="text-body-secondary">
						{about.season}{" "}
						{PHASE_TEXT[String(about.phase) as keyof typeof PHASE_TEXT]}
					</p>
				) : null}
				{door.download === "newer" ? (
					<>
						<p>This league is on a newer version of the game.</p>
						<button
							type="button"
							className="btn btn-primary"
							onClick={() => {
								location.reload();
							}}
						>
							Update
						</button>
					</>
				) : waiting || !about ? (
					<p>
						<span
							className="spinner-border spinner-border-sm me-2"
							aria-hidden
						/>
						Waiting for the league. Somebody who's in it has to have the game
						open for a minute.
					</p>
				) : (
					<PickTeam
						invite={invite}
						about={about}
						gms={door.gms}
						onTaken={() => {
							setDoor(undefined);
						}}
					/>
				)}
			</>
		);
	}

	return <div style={{ maxWidth: 500 }}>{content}</div>;
};

export default JoinLeague;
