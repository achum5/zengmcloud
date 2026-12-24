import { useEffect, useEffectEvent, useState, type MouseEvent } from "react";
import { GAME_NAME, PHASE_TEXT } from "../../common/constants.ts";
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
			className="mb-4"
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
				The link your friend sent you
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
						That's not a link to a league. Ask your friend to send it again.
						They can find it in the league, under Tools &gt; Multiplayer.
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
			showNotification({
				type: "info",
				text: `You're in! You run the ${team.region} ${team.name}. The link and everybody in the league are under Tools > Multiplayer.`,
				persistent: true,
				// (Good news isn't red.)
				extraClass: "",
			});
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
				<ProgressLine text="Downloading the league" done={mpDownloading ?? 0} />
				<p className="mt-3">
					The league gets stored on this device, so this only happens once. When
					it's done, you're in!
				</p>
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

	// (The # in the address is the league's link.)
	const toTaken = (event: MouseEvent) => {
		event.preventDefault();
		document.getElementById("join-taken")?.scrollIntoView();
	};

	return (
		<>
			<p>
				A friend invited you to their league. You run one team, your friends run
				theirs, and the computer runs the rest. Type your name, pick a team, and
				you're in. It's free, and there's no account to make.
			</p>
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
			{taken.length > 0 ? (
				<p>
					Already in this league on another device?{" "}
					<a href="#join-taken" onClick={toTaken}>
						Tap your team under "Taken".
					</a>
				</p>
			) : null}
			{free.length > 0 ? (
				<>
					<h2>Pick your team</h2>
					{list(free)}
				</>
			) : (
				<p>
					<b className="text-danger">This league is full!</b> Every team already
					has a GM.
				</p>
			)}
			{taken.length > 0 ? (
				<>
					<h2 id="join-taken">Taken</h2>
					<p>
						If one of these is you, tap it, and you can play on this device,
						too.
					</p>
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
		content = (
			<>
				<p>
					When a friend starts a multiplayer league, they get a link to send to
					you. Usually you just open it. If that didn't work, paste it here.
				</p>
				<PasteLink onInvite={setInvite} />
				<p>
					Don't have a link? <a href="/multiplayer">Start your own league</a>,
					or{" "}
					<a href="/multiplayer_help">read more about how multiplayer works</a>.
				</p>
			</>
		);
	} else if (door === "nothing") {
		content = (
			<p>
				There's no league at this link. It might have been deleted, or part of
				the link might be missing. Ask your friend to send it again.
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
						<p>
							This league is on a newer version of {GAME_NAME} than you have.
							Update, and then you can join.
						</p>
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
						This league isn't ready for new people yet. Somebody who's already
						in it has to have it open for a minute. Tell your friend, and leave
						this page open.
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
