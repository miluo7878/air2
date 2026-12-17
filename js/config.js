// ==================== 可选配置：自己的 TURN 服务器 ====================
//
// 跨网络（不同 Wi-Fi / 手机流量）时：
//   - 两台设备能直接打洞成功 → 走点对点直连，速度最快；
//   - 打不通 → 自动尝试内置公共 TURN，再不行走 MQTT 中继（一定能通，但较慢）。
//
// 如果你有一台公网服务器（例如装了 coturn 的云主机），把 TURN 信息填在下面，
// 跨网络传输会明显更稳、更快，也不依赖公共服务器。
//
// urls 示例：
//   ['turn:你的服务器IP:3478', 'turn:你的服务器IP:3478?transport=tcp', 'turns:你的域名:5349']
// username / credential：coturn 里配置的用户名和密码
//
// 什么都不填（默认）→ 只用内置的公共 STUN / TURN。
export const CUSTOM_TURN = {
  urls: [],
  username: '',
  credential: '',
};
