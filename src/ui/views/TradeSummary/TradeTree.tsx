import { useEffect, useState } from "react";
import { toWorker } from "../../util/toWorker.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { usePlayerFace } from "../../util/playerFaces.ts";
import { PlayerPicture } from "../../components/PlayerPicture.tsx";
import { TeamLogoInline } from "../../components/TeamLogoInline.tsx";
import { treeLeft, treeRows, type TreeLine } from "./treeRows.ts";
import type {
	TradeTree as Tree,
	TreeAsset,
	getTradeTrees,
} from "../../../worker/util/tradeTree.ts";

// THE TRADE TREE: what each team ended up with because of this trade. First
// who and what it still has from it, then everything that came of it, a line
// each: what it got, what it later turned those into, and so on, to where
// each branch ends. Worked out after the page is up, and shown only when
// something from the trade was traded on.

// (Spelled out, so that the production CSS keeps them.)
const LINE_CLASS: Record<TreeLine, string> = {
	none: "tt-line",
	through: "tt-line tt-line-through",
	tee: "tt-line tt-line-tee",
	elbow: "tt-line tt-line-elbow",
};

type Data = Awaited<ReturnType<typeof getTradeTrees>>;

const Face = ({ pid }: { pid: number }) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, undefined, lid);
	return (
		<span className="tt-face" aria-hidden="true">
			{face && (face.face || face.imgURL) ? (
				<PlayerPicture
					face={face.face}
					imgURL={face.imgURL}
					colors={face.colors}
					jersey={face.jersey}
					tid={face.tid}
					season={face.season}
					lazy
				/>
			) : null}
		</span>
	);
};

// "2030 1st (WAS)"
const pickName = ({ name, pick }: TreeAsset) =>
	pick?.abbrev ? `${name} (${pick.abbrev})` : name;

const Left = ({ tree }: { tree: Tree }) => {
	const { players, picks } = treeLeft(tree.got);
	return (
		<div className="tt-left">
			<div className="tt-label">
				{players.length + picks.length > 0 ? "Still has" : "Nothing left"}
			</div>
			{players.length > 0 ? (
				<div className="tt-men">
					{players.map((asset) => (
						<a
							key={asset.key}
							className="tt-man"
							href={helpers.leagueUrl(["player", asset.pid!])}
						>
							<Face pid={asset.pid!} />
							<span>{asset.name}</span>
						</a>
					))}
				</div>
			) : null}
			{picks.length > 0 ? <div>{picks.map(pickName).join(", ")}</div> : null}
		</div>
	);
};

const Deal = ({
	abbrev,
	eid,
	season,
}: {
	abbrev: string;
	eid: number;
	season: number;
}) => (
	<>
		Traded to{" "}
		<a href={helpers.leagueUrl(["trade_summary", eid])}>
			{abbrev}, {season}
		</a>
	</>
);

const End = ({
	asset: { end },
	elsewhere,
}: {
	asset: TreeAsset;
	elsewhere: boolean;
}) => {
	switch (end.type) {
		case "still":
			return <span className="tt-still">Still on team</span>;
		case "pick":
			return <span className="tt-still">Not used yet</span>;
		case "retired":
			return `Retired, ${end.season}`;
		case "signed":
			return `Left for ${end.abbrev}, ${end.season}`;
		case "released":
			return "Released";
		case "tradedWith":
			return (
				<>
					<Deal {...end} />
					{elsewhere ? ` with ${end.name}` : null}
				</>
			);
		case "traded": {
			const { alsoSent, got } = end.trade;
			return (
				<>
					<Deal {...end.trade} />{" "}
					{alsoSent.length > 0 ? (
						<span className="tt-others" title={alsoSent.join(", ")}>
							with {alsoSent.length}{" "}
							{alsoSent.length === 1 ? "other" : "others"}
						</span>
					) : null}
					{got.length === 0 ? " for nothing" : null}
				</>
			);
		}
		default:
			return null;
	}
};

const Side = ({ tree, stat }: { tree: Tree; stat: string }) => {
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const t = teamInfoCache[tree.tid];
	return (
		<section className="tt-side">
			<div className="tt-head">
				<TeamLogoInline
					imgURL={t?.imgURL}
					imgURLSmall={t?.imgURLSmall}
					size={32}
				/>
				<h3 className="tt-team">
					{tree.region} {tree.name}
				</h3>
				<div className="tt-total">
					{helpers.roundStat(tree.stat, "ws")} {stat}
				</div>
			</div>
			<Left tree={tree} />
			<ul className="tt-rows">
				{treeRows(tree.got).map(({ assets, elsewhere, lines }, i) => {
					const [asset] = assets;
					const drafted =
						asset.pid !== undefined && asset.pick?.pick !== undefined
							? `${asset.pick.season} ${helpers.draftSlot(asset.pick.round, asset.pick.pick)}`
							: undefined;
					return (
						<li key={i} className="tt-row">
							{lines.map((line, j) => (
								<span key={j} className={LINE_CLASS[line]} />
							))}
							<div
								className={
									assets.length > 1 ? "tt-what tt-what-several" : "tt-what"
								}
							>
								<div className="tt-name">
									{asset.pid !== undefined ? (
										<a href={helpers.leagueUrl(["player", asset.pid])}>
											{asset.name}
										</a>
									) : (
										assets.map(pickName).join(", ")
									)}
									{drafted ? <span className="tt-slot">{drafted}</span> : null}
								</div>
								<div className="tt-end">
									<End asset={asset} elsewhere={elsewhere} />
								</div>
							</div>
							<div className="tt-stat">
								{asset.stat !== undefined
									? helpers.roundStat(asset.stat, "ws")
									: null}
							</div>
						</li>
					);
				})}
			</ul>
		</section>
	);
};

const TradeTree = ({ eid, stat }: { eid: number; stat: string }) => {
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
	const [data, setData] = useState<{ eid: number; value: Data } | undefined>();

	useEffect(() => {
		if (gameSimInProgress) {
			return;
		}
		let cancelled = false;
		(async () => {
			const value = await toWorker("main", "getTradeTrees", eid);
			if (!cancelled) {
				setData({ eid, value });
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [eid, gameSimInProgress]);

	const trees = data?.eid === eid ? data.value : undefined;
	if (!trees || trees.every((tree) => tree.trades === 0)) {
		return null;
	}

	return (
		<div className="tt">
			<h2>Trade tree</h2>
			<div className="tt-cols">
				{trees.map((tree) => (
					<Side key={tree.tid} tree={tree} stat={stat} />
				))}
			</div>
		</div>
	);
};

export default TradeTree;
