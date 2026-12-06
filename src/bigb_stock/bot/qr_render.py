"""零外部依赖的 ISO/IEC 18004 标准 QR Code（Version 1–10, Byte 模式, ECC-L）离线渲染器。

设计目标：
- 严格遵守隐私与离线原则：微信 iLink 登录二维码 URL 含实时授权令牌，绝不发往第三方在线二维码服务；
- 同时输出 Web 前端可直接展示的 `data:image/svg+xml;base64,...` 矢量图，以及 NAS SSH 终端可直接微信扫码的
  UTF-8 半块字符（`▀`/`▄`/`█`/` `）紧凑二维码。
"""

from __future__ import annotations

import base64

# ISO/IEC 18004 Table 9 (Version 1..10, Error Correction Level L):
# (total_data_cw, ec_cw_per_block, g1_blocks, g1_data_cw, g2_blocks, g2_data_cw)
_VERSION_L_SPEC: dict[int, tuple[int, int, int, int, int, int]] = {
    1: (19, 7, 1, 19, 0, 0),
    2: (34, 10, 1, 34, 0, 0),
    3: (55, 15, 1, 55, 0, 0),
    4: (80, 20, 1, 80, 0, 0),
    5: (108, 26, 1, 108, 0, 0),
    6: (136, 18, 2, 68, 0, 0),
    7: (156, 20, 2, 78, 0, 0),
    8: (194, 24, 2, 97, 0, 0),
    9: (232, 30, 2, 116, 0, 0),
    10: (274, 18, 2, 68, 2, 69),
}

# ISO/IEC 18004 Table E.1 alignment pattern center coordinates
_ALIGNMENT_COORDS: dict[int, tuple[int, ...]] = {
    1: (),
    2: (6, 18),
    3: (6, 22),
    4: (6, 26),
    5: (6, 30),
    6: (6, 34),
    7: (6, 22, 38),
    8: (6, 24, 42),
    9: (6, 26, 46),
    10: (6, 28, 50),
}

# GF(256) with primitive polynomial x^8 + x^4 + x^3 + x^2 + 1 (0x11D)
_GF_EXP = [0] * 512
_GF_LOG = [0] * 256


def _init_gf256() -> None:
    x = 1
    for i in range(255):
        _GF_EXP[i] = x
        _GF_LOG[x] = i
        x <<= 1
        if x & 0x100:
            x ^= 0x11D
    for i in range(255, 512):
        _GF_EXP[i] = _GF_EXP[i - 255]


_init_gf256()


def _gf_mul(a: int, b: int) -> int:
    if a == 0 or b == 0:
        return 0
    return _GF_EXP[_GF_LOG[a] + _GF_LOG[b]]


def _rs_generator(degree: int) -> list[int]:
    poly = [1]
    for i in range(degree):
        root = _GF_EXP[i]
        nxt = [0] * (len(poly) + 1)
        for j, coeff in enumerate(poly):
            nxt[j] ^= coeff
            nxt[j + 1] ^= _gf_mul(coeff, root)
        poly = nxt
    return poly


def _rs_encode(data: list[int], ec_len: int) -> list[int]:
    gen = _rs_generator(ec_len)
    buf = list(data) + [0] * ec_len
    for i in range(len(data)):
        coef = buf[i]
        if coef != 0:
            for j in range(1, len(gen)):
                buf[i + j] ^= _gf_mul(gen[j], coef)
    return buf[len(data) :]


def _format_bits_l(mask: int) -> int:
    """计算 ECC-L（0b01）与指定掩码编号（0..7）的 15 位 BCH 格式信息。"""
    data = (0b01 << 3) | (mask & 0x7)
    rem = data << 10
    for bit in range(14, 9, -1):
        if rem & (1 << bit):
            rem ^= 0x537 << (bit - 10)
    return ((data << 10) | rem) ^ 0x5412


def _version_bits(version: int) -> int:
    """计算 Version >= 7 的 18 位 Golay 版本信息。"""
    rem = version << 12
    for bit in range(17, 11, -1):
        if rem & (1 << bit):
            rem ^= 0x1F25 << (bit - 12)
    return (version << 12) | rem


def _pick_version(payload_len: int) -> int:
    for ver in range(1, 11):
        total_data = _VERSION_L_SPEC[ver][0]
        header_bits = 4 + (8 if ver <= 9 else 16)
        max_bytes = (total_data * 8 - header_bits) // 8
        if payload_len <= max_bytes:
            return ver
    raise ValueError(f"QR payload too long ({payload_len} bytes; max 271 bytes for Version 10-L)")


def _build_codewords(payload: bytes, version: int) -> list[int]:
    total_data, ec_per_block, g1_blocks, g1_cw, g2_blocks, g2_cw = _VERSION_L_SPEC[version]
    bits: list[int] = []

    def _append_bits(val: int, width: int) -> None:
        for shift in range(width - 1, -1, -1):
            bits.append((val >> shift) & 1)

    # Mode indicator: Byte mode (0100) + character count indicator
    _append_bits(0b0100, 4)
    _append_bits(len(payload), 8 if version <= 9 else 16)
    for b in payload:
        _append_bits(b, 8)

    max_bits = total_data * 8
    term_len = min(4, max_bits - len(bits))
    _append_bits(0, term_len)
    while len(bits) % 8 != 0:
        bits.append(0)

    data_cw = [0] * (len(bits) // 8)
    for idx in range(len(data_cw)):
        byte_val = 0
        for b_i in range(8):
            byte_val = (byte_val << 1) | bits[idx * 8 + b_i]
        data_cw[idx] = byte_val

    pad_bytes = (0xEC, 0x11)
    pad_idx = 0
    while len(data_cw) < total_data:
        data_cw.append(pad_bytes[pad_idx % 2])
        pad_idx += 1

    # Split into RS blocks and interleave data + EC codewords
    data_blocks: list[list[int]] = []
    ec_blocks: list[list[int]] = []
    offset = 0
    for count, blk_len in ((g1_blocks, g1_cw), (g2_blocks, g2_cw)):
        for _ in range(count):
            blk = data_cw[offset : offset + blk_len]
            offset += blk_len
            data_blocks.append(blk)
            ec_blocks.append(_rs_encode(blk, ec_per_block))

    interleaved: list[int] = []
    max_data_len = max(len(b) for b in data_blocks)
    for i in range(max_data_len):
        for blk in data_blocks:
            if i < len(blk):
                interleaved.append(blk[i])
    for i in range(ec_per_block):
        for blk in ec_blocks:
            interleaved.append(blk[i])
    return interleaved


def _mask_cond(mask: int, r: int, c: int) -> bool:
    if mask == 0:
        return (r + c) % 2 == 0
    if mask == 1:
        return r % 2 == 0
    if mask == 2:
        return c % 3 == 0
    if mask == 3:
        return (r + c) % 3 == 0
    if mask == 4:
        return ((r // 2) + (c // 3)) % 2 == 0
    if mask == 5:
        return ((r * c) % 2 + (r * c) % 3) == 0
    if mask == 6:
        return (((r * c) % 2 + (r * c) % 3) % 2) == 0
    return (((r + c) % 2 + (r * c) % 3) % 2) == 0


def _penalty_score(mat: list[list[bool]]) -> int:
    n = len(mat)
    score = 0
    # Rule 1: runs of 5+ same-color modules in rows and columns
    for r in range(n):
        run = 1
        for c in range(1, n):
            if mat[r][c] == mat[r][c - 1]:
                run += 1
            else:
                if run >= 5:
                    score += run - 2
                run = 1
        if run >= 5:
            score += run - 2
    for c in range(n):
        run = 1
        for r in range(1, n):
            if mat[r][c] == mat[r - 1][c]:
                run += 1
            else:
                if run >= 5:
                    score += run - 2
                run = 1
        if run >= 5:
            score += run - 2
    # Rule 2: 2x2 same-color blocks
    for r in range(n - 1):
        for c in range(n - 1):
            v = mat[r][c]
            if v == mat[r][c + 1] == mat[r + 1][c] == mat[r + 1][c + 1]:
                score += 3
    # Rule 4: dark/light balance
    dark = sum(1 for row in mat for cell in row if cell)
    pct = (dark * 100) / (n * n)
    score += int(abs(pct - 50) // 5) * 10
    return score


def encode_qr_matrix(text: str) -> list[list[bool]]:
    """将 UTF-8 字符串编码为标准 QR Code 布尔矩阵（`True` 表示黑块）。"""
    payload = text.encode("utf-8")
    version = _pick_version(len(payload))
    size = 17 + 4 * version
    codewords = _build_codewords(payload, version)

    base: list[list[bool]] = [[False] * size for _ in range(size)]
    func: list[list[bool]] = [[False] * size for _ in range(size)]

    def _set_func(r: int, c: int, val: bool) -> None:
        if 0 <= r < size and 0 <= c < size:
            base[r][c] = val
            func[r][c] = True

    # 1. Three 7x7 finder patterns + 1-module white separators
    for fr, fc in ((0, 0), (0, size - 7), (size - 7, 0)):
        for dr in range(-1, 8):
            for dc in range(-1, 8):
                r, c = fr + dr, fc + dc
                if not (0 <= r < size and 0 <= c < size):
                    continue
                if 0 <= dr <= 6 and 0 <= dc <= 6:
                    is_dark = (
                        dr in {0, 6}
                        or dc in {0, 6}
                        or (2 <= dr <= 4 and 2 <= dc <= 4)
                    )
                else:
                    is_dark = False
                _set_func(r, c, is_dark)

    # 2. Timing patterns
    for i in range(8, size - 8):
        _set_func(6, i, i % 2 == 0)
        _set_func(i, 6, i % 2 == 0)

    # 3. Alignment patterns
    coords = _ALIGNMENT_COORDS[version]
    for ar in coords:
        for ac in coords:
            if func[ar][ac]:
                continue
            for dr in range(-2, 3):
                for dc in range(-2, 3):
                    is_dark = max(abs(dr), abs(dc)) != 1
                    _set_func(ar + dr, ac + dc, is_dark)

    # 4. Reserve format info areas + mandatory dark module
    for i in range(9):
        if i != 6:
            _set_func(8, i, False)
            _set_func(i, 8, False)
    for i in range(8):
        _set_func(8, size - 1 - i, False)
        _set_func(size - 1 - i, 8, False)
    _set_func(4 * version + 9, 8, True)

    # 5. Version info blocks (Version >= 7)
    if version >= 7:
        vbits = _version_bits(version)
        for i in range(18):
            bit = bool((vbits >> i) & 1)
            a, b = size - 11 + (i % 3), i // 3
            _set_func(a, b, bit)
            _set_func(b, a, bit)

    # 6. Place data + EC bits in standard right-to-left 2-column zigzag
    data_bits: list[bool] = [bool((cw >> shift) & 1) for cw in codewords for shift in range(7, -1, -1)]
    bit_idx = 0
    col = size - 1
    upward = True
    while col > 0:
        if col == 6:
            col -= 1
        row_iter = range(size - 1, -1, -1) if upward else range(size)
        for r in row_iter:
            for dc in (0, -1):
                c = col + dc
                if not func[r][c]:
                    base[r][c] = data_bits[bit_idx] if bit_idx < len(data_bits) else False
                    bit_idx += 1
        col -= 2
        upward = not upward

    # 7. Evaluate all 8 masks and apply lowest-penalty mask + BCH format bits
    best_mat: list[list[bool]] | None = None
    best_score = 10**9
    for mask in range(8):
        cand = [row[:] for row in base]
        for r in range(size):
            for c in range(size):
                if not func[r][c] and _mask_cond(mask, r, c):
                    cand[r][c] = not cand[r][c]
        fmt = _format_bits_l(mask)
        # Write 15 format bits (MSB=bit 14 -> LSB=bit 0) to both redundant locations
        fmt_coords_1 = (
            (8, 0), (8, 1), (8, 2), (8, 3), (8, 4), (8, 5), (8, 7), (8, 8),
            (7, 8), (5, 8), (4, 8), (3, 8), (2, 8), (1, 8), (0, 8),
        )
        fmt_coords_2 = (
            (size - 1, 8), (size - 2, 8), (size - 3, 8), (size - 4, 8),
            (size - 5, 8), (size - 6, 8), (size - 7, 8),
            (8, size - 8), (8, size - 7), (8, size - 6), (8, size - 5),
            (8, size - 4), (8, size - 3), (8, size - 2), (8, size - 1),
        )
        for idx in range(15):
            bit = bool((fmt >> (14 - idx)) & 1)
            r1, c1 = fmt_coords_1[idx]
            r2, c2 = fmt_coords_2[idx]
            cand[r1][c1] = bit
            cand[r2][c2] = bit
        sc = _penalty_score(cand)
        if sc < best_score:
            best_score = sc
            best_mat = cand

    assert best_mat is not None
    return best_mat


def render_qr_svg_data_uri(text: str, *, scale: int = 6, border: int = 4) -> str:
    """离线生成可直接在 `<img src="...">` 中展示的矢量 SVG Data URI（白底黑块，手机微信秒扫）。"""
    mat = encode_qr_matrix(text)
    n = len(mat)
    dim = (n + border * 2) * scale
    rects: list[str] = []
    for r, row in enumerate(mat):
        for c, dark in enumerate(row):
            if dark:
                rects.append(f'<rect x="{(c + border) * scale}" y="{(r + border) * scale}" width="{scale}" height="{scale}"/>')
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {dim} {dim}" width="{dim}" height="{dim}" shape-rendering="crispEdges">'
        f'<rect width="100%" height="100%" fill="#ffffff"/>'
        f'<g fill="#000000">{"".join(rects)}</g>'
        f"</svg>"
    )
    encoded = base64.b64encode(svg.encode("utf-8")).decode("ascii")
    return f"data:image/svg+xml;base64,{encoded}"


def render_qr_terminal(text: str, *, border: int = 2) -> str:
    """生成适用于暗色 SSH 终端的紧凑 UTF-8 半块二维码（白底反显，直接对着终端屏幕微信扫码）。"""
    mat = encode_qr_matrix(text)
    n = len(mat)
    padded = [[False] * (n + 2 * border) for _ in range(border)]
    for row in mat:
        padded.append([False] * border + row + [False] * border)
    padded.extend([[False] * (n + 2 * border) for _ in range(border)])
    if len(padded) % 2 == 1:
        padded.append([False] * (n + 2 * border))

    # 暗色终端下用高亮白块表示空白、深色空隙表示黑模块（反转色），识别率远高于正向块
    lines: list[str] = []
    for r in range(0, len(padded), 2):
        top = padded[r]
        bot = padded[r + 1]
        chars: list[str] = []
        for t_dark, b_dark in zip(top, bot, strict=True):
            t_white, b_white = not t_dark, not b_dark
            if t_white and b_white:
                chars.append("█")
            elif t_white and not b_white:
                chars.append("▀")
            elif not t_white and b_white:
                chars.append("▄")
            else:
                chars.append(" ")
        lines.append("".join(chars))
    return "\n".join(lines)
