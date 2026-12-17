import { FlowPath } from './FlowPath'

// 沿 mesh.svg 的可见管线绘制，动画在服务器边缘结束。
const routes: [string, number, number, [number, number]?][] = [
  ['M-4 112L78 155', 1.9, -0.5],
  ['M185 155L270 111', 1.9, -0.5, [270, 111]],
  ['M270 111L360 158L450 111', 2.5, -1, [450, 111]],
  ['M450 111L535 155', 1.9, -0.8],
  ['M642 155L724 112', 1.9, -0.8],
  ['M183 210L263 251', 1.7, -0.4],
  ['M457 251L537 210', 1.7, -1.2],
  ['M-4 256L132 327', 1.9, -0.9, [132, 327]],
  ['M132 327L257 262', 1.9, -0.9],
  ['M463 262L588 327', 1.9, -0.1, [588, 327]],
  ['M588 327L724 256', 1.9, -0.1],
  ['M360 363V371', 1.2, -0.5, [360, 371]],
  ['M360 371L270 418', 1.2, -0.5],
  ['M360 371L450 418', 1.2, -0.5],
]
export function LoginMesh() {
  return (
    <svg className="mesh-art" aria-hidden="true" viewBox="0 0 720 430" fill="none">
      <image href="/assets/mesh.svg" width="720" height="430" />
      {routes.map(([d, duration, delay, end]) => (
        <FlowPath key={d} d={d} duration={duration} delay={delay} color="#9affdf" end={end} />
      ))}
    </svg>
  )
}
