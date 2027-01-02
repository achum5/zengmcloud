// PROTOTYPES, never pushed: three phone layouts of the pro/college bracket.
import clsx from "clsx";
import type { ReactNode } from "react";

// rounds of one side: [round][game] = the game's place in that round
export type Cell = [number, number] | undefined;
const sidesOf = (numRounds: number): [number[][], number[][]] => {
	const left: number[][] = [];
	const right: number[][] = [];
	for (let r = 0; r < numRounds - 1; r++) {
		const half = 2 ** (numRounds - 2 - r);
		left.push(Array.from({ length: half }, (_, i) => half + i));
		right.push(Array.from({ length: half }, (_, i) => i));
	}
	return [left, right];
};

type Props = {
	kind: string;
	numRounds: number;
	game: (r: number, i: number, banner?: boolean) => ReactNode;
	banner: ReactNode;
	headings: [ReactNode, ReactNode] | undefined;
	bestOf: (r: number) => string | undefined;
};

const Rounds = ({
	rounds,
	game,
	right,
	from = 0,
}: {
	rounds: number[][];
	game: Props["game"];
	right?: boolean;
	from?: number;
}) => (
	<div className={clsx("full-bracket-region", { right })}>
		{rounds.map((round, r) =>
			r < from ? null : (
				<div className="full-bracket-round" key={r}>
					{round.map((i) => (
						<div className="full-bracket-slot" key={i}>
							{game(r, i)}
						</div>
					))}
				</div>
			),
		)}
	</div>
);

export const PhoneBracket = ({
	kind,
	numRounds,
	game,
	banner,
	headings,
	bestOf,
}: Props) => {
	const [left, right] = sidesOf(numRounds);
	const last = numRounds - 1;
	if (kind === "A") {
		return (
			<div className="phone-bracket phone-bracket-a mb-3">
				<div className="d-flex">
					<div style={{ flex: last, minWidth: 0 }}>
						<Rounds rounds={left} game={game} />
					</div>
					<div className="full-bracket-round" style={{ flex: 1, minWidth: 0 }}>
						<div className="full-bracket-slot position-relative">
							{game(last, 0)}
							<div className="phone-bracket-under">{banner}</div>
						</div>
					</div>
					<div style={{ flex: last, minWidth: 0 }}>
						<Rounds rounds={right} game={game} right />
					</div>
				</div>
			</div>
		);
	}
	if (kind === "B") {
		const rows = (side: number[][], up: boolean) => {
			const out = side.map((round, r) => (
				<div
					className={clsx("d-flex", { "phone-bracket-row-next": r > 0 })}
					key={r}
				>
					{round.map((i) => (
						<div className="phone-bracket-cell" key={i}>
							{game(r, i)}
						</div>
					))}
				</div>
			));
			return up ? out.reverse() : out;
		};
		return (
			<div
				className={clsx("phone-bracket phone-bracket-b mb-3", {
					"phone-bracket-wide": numRounds > 4,
				})}
			>
				{headings ? <h3 className="mb-1">{headings[0]}</h3> : null}
				{rows(left, false)}
				<div className="d-flex align-items-center my-2">
					<div
						style={{ flex: 1 }}
						className="text-end text-body-secondary pe-2"
					>
						{bestOf(last)}
					</div>
					<div className="phone-bracket-final">{game(last, 0)}</div>
					<div style={{ flex: 1 }} className="phone-bracket-beside">
						{banner}
					</div>
				</div>
				{rows(right, true)}
				{headings ? <h3 className="mt-1 mb-0">{headings[1]}</h3> : null}
			</div>
		);
	}
	return (
		<div
			className={clsx("phone-bracket phone-bracket-c mb-3", {
				"phone-bracket-tight": numRounds > 4,
			})}
		>
			{headings ? <h3 className="mb-1">{headings[0]}</h3> : null}
			<Rounds rounds={left} game={game} />
			<h3 className="mt-3 mb-1">Finals</h3>
			<div className="d-flex align-items-center">
				<div className="phone-bracket-final">{game(last, 0)}</div>
				<div className="phone-bracket-beside ms-3">{banner}</div>
			</div>
			{headings ? (
				<h3 className="mt-3 mb-1">{headings[1]}</h3>
			) : (
				<div className="mt-3" />
			)}
			<Rounds rounds={right} game={game} />
		</div>
	);
};

export const protoKind = () =>
	window.innerWidth < 768 ? localStorage.getItem("bracketProto") : null;
