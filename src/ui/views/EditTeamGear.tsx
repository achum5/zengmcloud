import { lazy, Suspense, useState } from "react";
import { DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import type {
	GearColor,
	TeamGear,
	TeamGearSet,
} from "../../common/playerGear.ts";
import type { View } from "../../common/types.ts";
import { useGearPreviewSize } from "../hooks/useGearPreviewSize.ts";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { confirm } from "../util/confirm.tsx";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { refreshPlayerFace, usePlayerFace } from "../util/playerFaces.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";
import {
	ColorPick,
	GEAR_POSES,
	GEAR_VIEWS,
	Row,
	SockStripesPick,
	Toggle,
} from "./CustomizePlayer/GearForm.tsx";
import type { GearPose, GearView } from "./LiveGame/court3d/GearPreview.tsx";

const GearPreview = lazy(() => import("./LiveGame/court3d/GearPreview.tsx"));

const SHOE_PARTS = [
	["color", "Upper"],
	["sole", "Sole"],
	["stripe", "Stripe"],
] as const;

// What everybody wears with one of the team's uniforms: the color of their
// gear, their socks, their shoes - each the players' own (Auto) unless
// picked.
const SetForm = ({
	id,
	title,
	set,
	colors,
	onChange,
}: {
	id: string;
	title: string;
	set: TeamGearSet;
	colors: [string, string, string];
	onChange: (set: TeamGearSet) => void;
}) => {
	const put = <K extends keyof TeamGearSet>(
		key: K,
		value: TeamGearSet[K] | undefined,
	) => {
		const next = { ...set };
		if (value === undefined) {
			delete next[key];
		} else {
			next[key] = value;
		}
		onChange(next);
	};
	return (
		<>
			<h3>{title}</h3>
			<Row id={`${id}-gear`} label="Sleeves, tights and bands">
				<ColorPick
					id={`${id}-gear`}
					auto
					value={set.gear}
					colors={colors}
					label={`${title} gear`}
					onChange={(c) => {
						put("gear", c);
					}}
				/>
			</Row>
			<Row id={`${id}-socks`} label="Socks">
				<ColorPick
					id={`${id}-socks`}
					auto
					value={set.sock}
					colors={colors}
					label={`${title} socks`}
					onChange={(c) => {
						put("sock", c);
					}}
				/>
			</Row>
			<Row id={`${id}-sock-stripes`} label="Sock stripes">
				<SockStripesPick
					id={`${id}-sock-stripes`}
					value={set.sockStripes}
					colors={colors}
					onChange={(v) => {
						put("sockStripes", v);
					}}
				/>
			</Row>
			<Row id={`${id}-shoes`} label="Shoes">
				<select
					id={`${id}-shoes`}
					className="form-select form-select-sm"
					style={{ width: "auto" }}
					value={set.shoe ? "team" : "own"}
					onChange={(event) => {
						put(
							"shoe",
							event.target.value === "team"
								? { color: "black", sole: "white", stripe: "team1" }
								: undefined,
						);
					}}
				>
					<option value="own">Players' own</option>
					<option value="team">Custom</option>
				</select>
			</Row>
			{set.shoe ? (
				<div className="d-flex flex-wrap gap-3 mb-2">
					{SHOE_PARTS.map(([part, text]) => (
						<span key={part} className="d-inline-flex align-items-center gap-1">
							<span className="text-body-secondary small">{text}</span>
							<ColorPick
								value={set.shoe![part]}
								colors={colors}
								label={`${title} shoes ${text.toLowerCase()} color`}
								onChange={(c: GearColor | undefined) => {
									put("shoe", { ...set.shoe!, [part]: c ?? set.shoe![part] });
								}}
							/>
						</span>
					))}
				</div>
			) : null}
		</>
	);
};

// TEAM GEAR: what a whole team wears in the 3D game with its home uniform
// and its road one (see common/playerGear.ts TeamGear), shown on one of its
// players. A player's own picks in Customize Player still win.
const EditTeamGear = ({
	tid,
	abbrev,
	region,
	name,
	colors: teamColors,
	jersey,
	jerseySkins,
	gear: saved,
	players,
	season,
}: View<"editTeamGear">) => {
	useTitleBar({
		title: "Team Gear",
		customMenu: undefined,
	});

	const colors = teamColors ?? DEFAULT_TEAM_COLORS;
	const [gear, setGear] = useState<TeamGear>(saved ?? {});
	const [saving, setSaving] = useState(false);
	const [side, setSide] = useState<"home" | "away">("home");
	const [view, setView] = useState<GearView>("full");
	const [pose, setPose] = useState<GearPose>("stand");
	const size = useGearPreviewSize();
	// The players with gear of their own picked: it wins over the team's.
	const [picked, setPicked] = useState(
		() => new Set(players.filter((p) => p.picked).map((p) => p.pid)),
	);
	const [pid, setPid] = useState<number | undefined>(players[0]?.pid);
	const shown = players.find((p) => p.pid === pid) ?? players[0];
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(shown?.pid, undefined, lid);

	const put = (which: "home" | "road", set: TeamGearSet) => {
		setGear((was) => {
			const next = { ...was };
			if (Object.keys(set).length > 0) {
				next[which] = set;
			} else {
				delete next[which];
			}
			return next;
		});
	};

	const save = async () => {
		setSaving(true);
		try {
			await toWorker("main", "updateTeamGear", { tid, gear });
			showNotification({
				type: "success",
				text: "Team gear saved.",
			});
			realtimeUpdate([], helpers.leagueUrl(["manage_teams"]));
		} catch (error) {
			showNotification({
				type: "error",
				text: `Could not save team gear: ${(error as Error).message}`,
				persistent: true,
			});
		} finally {
			setSaving(false);
		}
	};

	const resetPlayers = async () => {
		const proceed = await confirm(
			`Reset the gear picked for ${picked.size} ${helpers.plural("player", picked.size)} on this team?`,
			{ okText: "Reset" },
		);
		if (!proceed) {
			return;
		}
		const pids = await toWorker("main", "resetTeamPlayersGear", { tid });
		for (const reset of pids) {
			refreshPlayerFace(reset);
		}
		setPicked(new Set());
	};

	return (
		<>
			<h2>
				{region} {name} ({abbrev})
			</h2>
			<div className="d-flex flex-wrap gap-3 mb-3">
				<div className="d-flex flex-column gap-2" style={{ width: size.width }}>
					<Suspense fallback={<div style={size} />}>
						<GearPreview
							pid={shown?.pid ?? 0}
							face={face?.face}
							picks={face?.gear}
							realShoe={face?.realShoe}
							real={face?.realGear}
							age={face?.age}
							dress={{ colors, ...(jersey ? { jersey } : {}), gear }}
							skins={jerseySkins}
							side={side}
							wordmark={side === "home" ? name : region}
							jerseyNumber={face?.jerseyNumber ?? ""}
							lastName={shown?.lastName ?? ""}
							hgt={face?.hgt}
							weight={face?.weight}
							season={season}
							view={view}
							pose={pose}
							width={size.width}
							height={size.height}
						/>
					</Suspense>
					<Toggle
						label="Uniform"
						options={[
							["home", "Home"],
							["away", "Road"],
						]}
						value={side}
						onChange={setSide}
					/>
					<Toggle
						label="View"
						options={GEAR_VIEWS}
						value={view}
						onChange={setView}
					/>
					<Toggle
						label="Pose"
						options={GEAR_POSES}
						value={pose}
						onChange={setPose}
					/>
					{players.length > 0 ? (
						<select
							className="form-select form-select-sm"
							aria-label="Player shown"
							value={shown?.pid}
							onChange={(event) => {
								setPid(Number(event.target.value));
							}}
						>
							{players.map((p) => (
								<option key={p.pid} value={p.pid}>
									{p.name}
									{picked.has(p.pid) ? " (own gear)" : ""}
								</option>
							))}
						</select>
					) : null}
				</div>

				<div style={{ flex: "1 1 240px", minWidth: 0 }}>
					<SetForm
						id="team-gear-home"
						title="Home"
						set={gear.home ?? {}}
						colors={colors}
						onChange={(set) => {
							put("home", set);
							setSide("home");
						}}
					/>
					<SetForm
						id="team-gear-road"
						title="Road"
						set={gear.road ?? {}}
						colors={colors}
						onChange={(set) => {
							put("road", set);
							setSide("away");
						}}
					/>
				</div>
			</div>

			<div className="d-flex gap-2">
				<button
					type="button"
					className="btn btn-primary"
					disabled={saving}
					onClick={save}
				>
					Save
				</button>
				<a
					className="btn btn-secondary"
					href={helpers.leagueUrl(["manage_teams"])}
				>
					Cancel
				</a>
				{picked.size > 0 ? (
					<button
						type="button"
						className="btn btn-light-bordered ms-auto"
						onClick={resetPlayers}
					>
						Reset players' own gear
					</button>
				) : null}
			</div>
		</>
	);
};

export default EditTeamGear;
