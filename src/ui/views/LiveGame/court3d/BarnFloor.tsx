// Williams Arena, 2025–26. Approximate lettering and dimensions in barn.md.
export const BarnFloor = ({ apron }: { apron: number }) => (
	<g textAnchor="middle" fill="#ffcc33" fontWeight="bold">
		{[-apron / 2, 50 + apron / 2].map(y => (
			<g key={y} transform={`translate(47 ${y}) rotate(${y < 0 ? 180 : 0})`}>
				{[-49, 49].map(x => (
					<text key={x} x={x} y={0.8} fill="white" fontFamily="sans-serif" textLength={5} lengthAdjust="spacingAndGlyphs" fontSize={2.2} fontWeight="900">Cub</text>
				))}
			</g>
		))}
		{[16, 78].map(x => (
			<g key={x} transform={`translate(${x} 25) rotate(${x === 16 ? -90 : 90})`}>
				<path
					fill="none"
					stroke="#ffcc33"
					strokeWidth={0.16}
					d="M-5 -1.7H-2.5Q-1 -1.7 -1.9 0Q-1 1.7 -2.5 1.7H-5Z M-3.7 -1h.7v.6h-.7Z M-3.7 .4h.7v.6h-.7Z"
				/>
				<path d="M-1.6 -1.7H.5V1.7H-.9V-.6H-1.6Z M5 -1.7V-.6H2.3V.6H3.7V.2H3V-.3H5V1.7H1V-1.7Z" />
			</g>
		))}
		{[[33, 9], [63, 41]].map(([x, y]) => (
			<g key={x} transform={`translate(${x} ${y})`} fontFamily="serif">
				<rect x={-5} y={-3} width={10} height={5.5} fill="#192439" />
				<text y={1.7} fill="white" fontSize={1.65} letterSpacing={0.2}>CAMBRIA</text>
				<text y={4} fill="#192439" fontSize={1.4}>COURT</text>
			</g>
		))}
		<g transform={`translate(47 ${50 + apron / 2})`} fontFamily="serif">
			<text x={-13} y={1} fontStyle="italic" fontSize={3.6} textLength={18} lengthAdjust="spacingAndGlyphs">The Barn</text>
			<text x={13} y={0.2} fontSize={2.5} textLength={18} lengthAdjust="spacingAndGlyphs">WILLIAMS</text>
			<text x={13} y={1.6} fontSize={1.4} letterSpacing={0.6}>ARENA</text>
		</g>
	</g>
);
