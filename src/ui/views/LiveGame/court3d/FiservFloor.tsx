// 2025–26, in LiveCourt feet. Measurements and compromises in fiserv.md.
const navy = "#002855";
const gold = "#ffcc00";
const blue = "#99c8ea";
const bands = [
	gold,
	navy,
	blue,
	gold,
	navy,
	blue,
	gold,
	navy,
	blue,
	gold,
	navy,
	blue,
];

const monogram = [
	"M-11 -10H-3L-1.5 -9L0 -10H7L5.8 -8.5V1.5L7 3H1L2 1.5V-6L-1.5 -4L-5 -6V1.5L-4 3H-11L-9.5 1.5V-8.5Z",
	"M-5 -4H2L1 -3V6H6V-3L5 -4H12L11 -3V7L8 9H-2L-5 7L-4 6V-3Z",
];

export const FiservFloor = ({
	word,
	team,
	center,
	real,
}: {
	word: string;
	team: string;
	center: boolean;
	real: boolean;
}) => (
	<g textAnchor="middle" fontFamily="sans-serif" fontWeight="900">
		{[0, 180].map((angle) => (
			<g key={angle} transform={`rotate(${angle} 47 25)`}>
				{bands.map((color, i) => (
					<rect
						key={i}
						x={-5}
						y={-2.5 + (i * 55) / 12}
						width={5}
						height={55 / 12 + 0.01}
						fill={color}
					/>
				))}
				<rect x={0} y={-2.5} width={9} height={2.5} fill={blue} />
				<rect x={85} y={-2.5} width={9} height={2.5} fill={gold} />
				<rect x={9} y={-2.5} width={76} height={2.5} fill={navy} />
				<g transform={angle ? "rotate(180 47 -1.25)" : undefined}>
					<text
						x={47}
						y={-0.45}
						fontSize={2.35}
						textLength={angle ? 37 : 35}
						lengthAdjust="spacingAndGlyphs"
						fill={gold}
					>
						{(angle ? team : word).toUpperCase()}
					</text>
				</g>
				<g transform="translate(15.5 25) rotate(-90) skewX(-10)" fill="white">
					<text
						fontSize={2}
						y={-0.15}
						textLength={5}
						lengthAdjust="spacingAndGlyphs"
					>
						BIG
					</text>
					<text
						fontSize={2}
						y={1.5}
						textLength={8}
						lengthAdjust="spacingAndGlyphs"
					>
						EAST
					</text>
					<path d="M-4 2Q0 1.6 4 2L4 2.4Q0 2  -4 2.4Z" />
				</g>
				{real ? (
					<g transform={angle ? "rotate(180 32 8)" : undefined}>
						<text
							x={32}
							y={8.7}
							fontSize={2}
							textLength={10}
							lengthAdjust="spacingAndGlyphs"
							fill="#282326"
						>
							fiserv.forum
						</text>
					</g>
				) : null}
				{real ? (
					<g transform={`translate(62 8) rotate(${angle})`} fill={navy}>
						<circle r={2.55} />
						<text fill="white" y={0.7} fontFamily="serif" fontSize={2.4}>
							AL
						</text>
						<text y={-2.7} fontSize={0.8}>
							AL McGUIRE
						</text>
						<text y={3.35} fontSize={0.8}>
							COURT
						</text>
					</g>
				) : null}
			</g>
		))}
		{center ? (
			<g transform="translate(47 25)" fill="white">
				{monogram.map((d) => (
					<g key={d}>
						<path d={d} stroke={gold} strokeWidth={2.3} />
						<path d={d} stroke={navy} strokeWidth={1.6} />
						<path d={d} stroke={gold} strokeWidth={0.24} />
					</g>
				))}
			</g>
		) : null}
	</g>
);
