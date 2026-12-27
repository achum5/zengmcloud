import type { LineupPic } from "../../worker/util/lineupPictures.ts";
import { PlayerPicture } from "./PlayerPicture.tsx";
import { helpers } from "../util/helpers.ts";

// A FIVE, PICTURED: each man's head and shoulders in his uniform, side by
// side, his name under him, each a link to him.

const W = 58;
// The face drawn this much wider than its frame, so he fills it.
const ZOOM = 1.06;

// One of them. `label` in place of his name, and `dim` to grey him out.
// `slot` is the width he takes, his picture centred in it, when that is wider
// than his picture (a small picture with room for his name under it).
export const LineupFace = ({
	pid,
	pic,
	colors,
	jersey,
	season,
	tid,
	scale = 1,
	slot,
	label,
	dim,
}: {
	pid: number;
	pic: LineupPic | undefined;
	colors?: [string, string, string];
	jersey?: string;
	// The season that uniform is from, and whose it is (see PlayerPicture).
	season: number | undefined;
	tid: number | undefined;
	scale?: number;
	slot?: number;
	label?: string;
	dim?: boolean;
}) => {
	const w = Math.round(W * scale);
	const h = Math.round(w * 1.42);
	const inner = w * ZOOM;
	return (
		<a
			href={helpers.leagueUrl(["player", pid])}
			className="lift-link d-block flex-shrink-0 text-body"
			style={{ width: Math.max(w, slot ?? 0) }}
			title={pic?.name}
		>
			<div
				style={{
					width: w,
					height: h,
					margin: "0 auto",
					overflow: "hidden",
					...(dim ? { filter: "grayscale(1)", opacity: 0.45 } : {}),
				}}
			>
				<div
					style={{
						width: inner,
						height: inner * 1.5,
						marginLeft: (w - inner) / 2,
						marginTop: -inner * 0.02,
					}}
				>
					{pic ? (
						<PlayerPicture
							face={pic.face}
							imgURL={pic.imgURL}
							colors={colors}
							jersey={jersey}
							season={season}
							tid={tid}
							lazy
						/>
					) : null}
				</div>
			</div>
			<div
				className="text-truncate text-center"
				style={{
					fontSize: Math.max(10, Math.round(11 * scale)),
					fontWeight: 600,
					lineHeight: 1.2,
					marginTop: scale < 1 ? 1 : 3,
				}}
			>
				{label ?? pic?.name ?? "?"}
			</div>
		</a>
	);
};

export const LineupFaces = ({
	pids,
	pics,
	colors,
	jersey,
	season,
	tid,
	scale = 1,
	slot,
}: {
	pids: number[];
	pics: Record<number, LineupPic> | undefined;
	colors?: [string, string, string];
	jersey?: string;
	// The season that uniform is from, and whose it is (see PlayerPicture).
	season: number | undefined;
	tid: number | undefined;
	scale?: number;
	slot?: number;
}) => (
	<div className="d-flex" style={{ gap: Math.round(4 * scale) }}>
		{pids.map((pid) => (
			<LineupFace
				key={pid}
				pid={pid}
				pic={pics?.[pid]}
				colors={colors}
				jersey={jersey}
				season={season}
				tid={tid}
				scale={scale}
				slot={slot}
			/>
		))}
	</div>
);
