"""受限量化指标公式 DSL 编译器与严格因果求值引擎。

所属层级：
    指标公式安全沙箱层（``bigb_stock.indicators``），落地架构红线第 4 条（AI 与脚本安全边界）。

三层纵深安全防御体系（100% 纯手写，零 ``eval`` / 零 ``exec`` / 零 Python ``ast`` 模块 / 零动态导入）：
    1. **词法安全层（``tokenize_dsl``）**：
       强制源码长度上限（``MAX_FORMULA_CHARS=4096``），采用白名单字符扫描；
       在词法阶段直接拒绝容器/元编程字符（``[]{}```、``$``、``\\`` 等）、属性访问点号（``.``）
       与双下划线魔术名（``__*``），从源头阻断属性链逃逸与对象图遍历攻击。
    2. **递归下降语法与白名单校验层（``_DSLParser`` / ``parse_dsl``）**：
       手写递归下降解析器构造只读自定义语法树；限制最大语句数（``MAX_STATEMENTS=64``）与最大表达式
       嵌套深度（``MAX_NESTING_DEPTH=16``）防范栈溢出与 DoS；函数调用强校验 ``WHITELISTED_FUNCTIONS``；
       赋值目标禁止覆写内置序列、关键字或白名单函数，未定义变量一律抛出 ``DSLSecurityError``。
    3. **因果求值与边界防护层（``_DSLEvaluator`` / ``evaluate_dsl``）**：
       纯 Python 逐 K 线严格因果求值（杜绝未来函数泄漏），所有滚动周期参数受 ``[min_val, MAX_WINDOW_PERIOD]``
       边界钳制防超大滑窗资源耗尽；支持标量/序列广播、空值传播与除零保护；输出与 ``builtin.compute_indicators``
       完全一致的 ``overlays`` / ``panes`` / ``markers`` / ``signals`` 协议。

同时提供 ``translate_formula_to_dsl``，支持将 TradingView Pine Script / 通达信公式通过 LLM 转译，
并强制经 ``parse_dsl`` 编译校验后方可落盘或运行。
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

# 安全资源配额上限（防范超长公式、海量语句、深层递归与超大滑窗引发的 CPU/内存 DoS）
MAX_FORMULA_CHARS = 4096
MAX_STATEMENTS = 64
MAX_NESTING_DEPTH = 16
MAX_WINDOW_PERIOD = 2000

# 内置只读行情序列白名单（不可被用户赋值覆盖）：开高低收、量、额、振幅、名义/自由换手率
BUILTIN_SERIES: frozenset[str] = frozenset({"O", "H", "L", "C", "V", "AMT", "AMP", "TR", "TRF"})

# 允许在公式中调用的量化函数严格白名单（全部纯因果实现，无任何 IO/反射/未来引用函数）
WHITELISTED_FUNCTIONS: frozenset[str] = frozenset(
    {
        "MA",
        "EMA",
        "SMA",
        "REF",
        "HHV",
        "LLV",
        "STD",
        "ATR",
        "RSI",
        "MACD",
        "BOLL",
        "CROSS",
        "COUNT",
        "BARSLAST",
        "IF",
        "ABS",
        "MAX",
        "MIN",
    }
)

# 保留关键字集合（逻辑运算符、布尔字面量与绘图/信号顶层指令）
_KEYWORDS: frozenset[str] = frozenset({"AND", "OR", "NOT", "TRUE", "FALSE", "PLOT", "SIGNAL"})

# 未指定 color 时 PLOT 语句的默认暗色终端轮换色板
_PLOT_COLORS: tuple[str, ...] = (
    "#2962ff",
    "#ff9800",
    "#ffd54f",
    "#e040fb",
    "#26c6da",
    "#66bb6a",
    "#ff5252",
)

# 用于剥离 LLM 输出中可能包裹的 Markdown 代码围栏
_CODE_FENCE_RE = re.compile(r"^```[a-zA-Z0-9_-]*\s*\n(.*?)\n```$", re.DOTALL)


class DSLError(ValueError):
    """受限公式 DSL 解析或求值的基础异常类。"""


class DSLSyntaxError(DSLError):
    """受限公式 DSL 语法或参数个数/类型错误。"""


class DSLSecurityError(DSLError):
    """受限公式 DSL 安全护栏拦截异常（非法字符、属性访问、非白名单函数、越界参数或超额配额）。"""


# ----------------------------------------------------------------------
# 1. 词法分析器（纯手写扫描器 —— 零 Python 标准库语法树、零动态求值）
# ----------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Token:
    """词法分析产出的不可变词元。

    Attributes:
        kind: 词元类型，取值为 ``NUMBER`` / ``STRING`` / ``IDENT`` / ``ASSIGN`` / ``OP`` /
            ``LPAREN`` / ``RPAREN`` / ``COMMA`` / ``SEMI`` / ``EOF``。
        value: 原始词素文本（字符串字面量已剥离外层引号）。
        pos: 该词元在源公式字符串中的 0-based 字符偏移，用于精确报错定位。
    """

    kind: str  # NUMBER | STRING | IDENT | ASSIGN | OP | LPAREN | RPAREN | COMMA | SEMI | EOF
    value: str
    pos: int


def tokenize_dsl(source: str) -> list[Token]:
    """将公式源码扫描为安全白名单词元流（末尾固定附加 ``EOF`` 词元）。

    安全拦截要点：
        - 先拦截非字符串入参与超长公式（``> MAX_FORMULA_CHARS``）；
        - 逐字符识别单行注释（``#`` 与 ``//``），忽略空白；
        - 显式封杀方括号、花括号、反引号、属性点号 ``.`` 及非数值尾随字符（防止 ``1.__class__`` 等绕过）；
        - 显式封杀双下划线开头的魔术标识符（``__import__``、``__builtins__`` 等）以及标识符紧跟 ``.``。

    Args:
        source: 原始 DSL 公式文本。

    Returns:
        按源码顺序排列的 ``Token`` 列表，最后一项为 ``Token("EOF", "", len(source))``。

    Raises:
        DSLSyntaxError: 当源码不是字符串、字符串字面量未闭合或出现未知非法字符时抛出。
        DSLSecurityError: 当长度超限或命中安全禁用词法模式时抛出。
    """
    if not isinstance(source, str):
        raise DSLSyntaxError("formula must be a string")
    if len(source) > MAX_FORMULA_CHARS:
        raise DSLSecurityError(
            f"formula length {len(source)} exceeds maximum allowed {MAX_FORMULA_CHARS} chars"
        )

    tokens: list[Token] = []
    n = len(source)
    i = 0

    while i < n:
        ch = source[i]

        if ch in " \t\r\n":
            i += 1
            continue

        # 单行注释：兼容通达信/JS 风格 "// ..." 与 Python 风格 "# ..."
        if ch == "#" or (ch == "/" and i + 1 < n and source[i + 1] == "/"):
            while i < n and source[i] != "\n":
                i += 1
            continue

        # 安全封杀：禁止下标索引、集合/字典字面量、反引号、位运算、转义与格式化元字符
        if ch in "[]{}`@$\\~|^&?%":
            raise DSLSecurityError(f"forbidden character {ch!r} at position {i}")

        # 安全封杀：数字小数点之外的任何 '.' 均视为属性访问企图直接拦截
        if ch == ".":
            raise DSLSecurityError(f"attribute access '.' is forbidden in formula DSL (position {i})")

        # 双字符运算符优先匹配（赋值 ':=' 与比较 '>=', '<=', '==', '!='）
        two = source[i : i + 2]
        if two == ":=":
            tokens.append(Token("ASSIGN", ":=", i))
            i += 2
            continue
        if two in {">=", "<=", "==", "!="}:
            tokens.append(Token("OP", two, i))
            i += 2
            continue

        # 单字符分隔符与算术/比较/关键字参数等号运算符
        if ch == "(":
            tokens.append(Token("LPAREN", "(", i))
            i += 1
            continue
        if ch == ")":
            tokens.append(Token("RPAREN", ")", i))
            i += 1
            continue
        if ch == ",":
            tokens.append(Token("COMMA", ",", i))
            i += 1
            continue
        if ch == ";":
            tokens.append(Token("SEMI", ";", i))
            i += 1
            continue
        if ch in "+-*/><=":
            tokens.append(Token("OP", ch, i))
            i += 1
            continue

        # 字符串字面量（支持单引号与双引号，禁止跨行未闭合）
        if ch in {'"', "'"}:
            quote = ch
            start = i
            i += 1
            chars: list[str] = []
            while i < n and source[i] != quote:
                if source[i] == "\n":
                    raise DSLSyntaxError(f"unterminated string literal at position {start}")
                chars.append(source[i])
                i += 1
            if i >= n:
                raise DSLSyntaxError(f"unterminated string literal at position {start}")
            i += 1  # 消耗闭合引号
            tokens.append(Token("STRING", "".join(chars), start))
            continue

        # 数值字面量（仅允许纯整数或标准小数 \d+(?:\.\d+)?，禁止尾随字母/下划线/二次点号防语法混淆）
        if ch.isdigit():
            start = i
            has_dot = False
            while i < n and (source[i].isdigit() or (source[i] == "." and not has_dot)):
                if source[i] == ".":
                    if i + 1 >= n or not source[i + 1].isdigit():
                        raise DSLSecurityError(f"invalid '.' token after number at position {i}")
                    has_dot = True
                i += 1
            if i < n and (source[i].isalpha() or source[i] == "_" or source[i] == "."):
                raise DSLSecurityError(f"unexpected suffix after number at position {i}")
            tokens.append(Token("NUMBER", source[start:i], start))
            continue

        # 标识符（[A-Za-z_][A-Za-z0-9_]*），拦截双下划线魔术名与紧跟属性访问符 '.'
        if ch.isalpha() or ch == "_":
            start = i
            while i < n and (source[i].isalnum() or source[i] == "_"):
                i += 1
            ident = source[start:i]
            if ident.startswith("__"):
                raise DSLSecurityError(f"dunder identifier {ident!r} is forbidden (position {start})")
            if i < n and source[i] == ".":
                raise DSLSecurityError(
                    f"attribute access '{ident}.' is forbidden in formula DSL (position {i})"
                )
            tokens.append(Token("IDENT", ident, start))
            continue

        raise DSLSyntaxError(f"unexpected character {ch!r} at position {i}")

    tokens.append(Token("EOF", "", n))
    return tokens


# ----------------------------------------------------------------------
# 2. 自定义语法树节点与手写递归下降解析器（零 Python ast 模块）
# ----------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class NumberNode:
    """数值常量节点（统一以 ``float`` 存储）。"""

    value: float


@dataclass(frozen=True, slots=True)
class StringNode:
    """字符串常量节点（仅用于 ``PLOT`` / ``SIGNAL`` 标签与样式配置）。"""

    value: str


@dataclass(frozen=True, slots=True)
class BoolNode:
    """布尔常量节点（``TRUE`` / ``FALSE``，求值时转为 ``1.0`` / ``0.0``）。"""

    value: bool


@dataclass(frozen=True, slots=True)
class IdentNode:
    """变量/内置序列引用节点（已在解析期校验合法性并标准化为大写）。"""

    name: str


@dataclass(frozen=True, slots=True)
class UnaryOpNode:
    """一元运算节点（支持 ``+``、``-`` 与逻辑非 ``NOT``）。"""

    op: str
    operand: ExprNode


@dataclass(frozen=True, slots=True)
class BinaryOpNode:
    """二元运算节点（算术 ``+-*/``、比较 ``> >= < <= == !=`` 与逻辑 ``AND``/``OR``）。"""

    op: str
    left: ExprNode
    right: ExprNode


@dataclass(frozen=True, slots=True)
class CallNode:
    """白名单函数调用节点（记录大写函数名、位置参数元组与关键字参数键值对）。"""

    func: str
    args: tuple[ExprNode, ...]
    kwargs: tuple[tuple[str, ExprNode], ...]


ExprNode = NumberNode | StringNode | BoolNode | IdentNode | UnaryOpNode | BinaryOpNode | CallNode


@dataclass(frozen=True, slots=True)
class AssignStmt:
    """变量赋值语句节点（支持单目标 ``X := expr`` 与多通道解包 ``UP, MID, LO := BOLL(...)``）。"""

    targets: tuple[str, ...]
    expr: ExprNode


@dataclass(frozen=True, slots=True)
class PlotStmt:
    """绘图声明语句节点：``PLOT(expr, "label", color=..., pane="main"|"sub", kind="line"|"histogram")``。"""

    expr: ExprNode
    label: str
    color: str | None
    pane: Literal["main", "sub"]
    kind: Literal["line", "histogram"]


@dataclass(frozen=True, slots=True)
class SignalStmt:
    """买卖信号语句节点：``SIGNAL(cond_expr, "BUY"|"SELL", label=...)``。"""

    cond: ExprNode
    direction: Literal["BUY", "SELL"]
    label: str


StmtNode = AssignStmt | PlotStmt | SignalStmt


@dataclass(frozen=True, slots=True)
class DSLProgram:
    """已完成语法与安全校验的可执行 DSL 程序表示。

    Attributes:
        statements: 按源码书写顺序排列的语句节点元组。
        variables: 程序中声明的全部用户变量名（去重升序）。
    """

    statements: tuple[StmtNode, ...]
    variables: tuple[str, ...]


class _DSLParser:
    """LL(2) 手写递归下降语法解析器。

    表达式运算符优先级（由低到高）：
        ``OR`` -> ``AND`` -> ``NOT`` -> 比较（``> >= < <= == !=``） -> 加减（``+ -``）
        -> 乘除（``* /``） -> 一元（``+ -``） -> 原子/括号/白名单函数调用。

    在解析期同步完成静态作用域校验（变量先定义后使用、禁止覆写保留名）、函数白名单校验及深度/语句数限流。
    """

    def __init__(self, tokens: list[Token]) -> None:
        self._tokens = tokens
        self._pos = 0
        # 追踪已按顺序声明的用户变量集合，确保无前向引用与未定义标识符逃逸
        self._defined_vars: set[str] = set()

    def _peek(self, offset: int = 0) -> Token:
        """前瞻偏移 ``offset`` 处的词元（越界时固定返回末尾 ``EOF``）。"""
        idx = self._pos + offset
        if idx >= len(self._tokens):
            return self._tokens[-1]
        return self._tokens[idx]

    def _advance(self) -> Token:
        """消耗并返回当前词元，游标前进一步（停留在 ``EOF`` 不越界）。"""
        tok = self._tokens[self._pos]
        if self._pos < len(self._tokens) - 1:
            self._pos += 1
        return tok

    def _expect(self, kind: str, value: str | None = None) -> Token:
        """断言当前词元匹配预期类型（及可选词素值），否则抛出带位置信息的语法错误。"""
        tok = self._peek()
        if tok.kind != kind or (value is not None and tok.value != value):
            exp = f"{kind}({value})" if value else kind
            raise DSLSyntaxError(f"expected {exp}, got {tok.kind}({tok.value!r}) at position {tok.pos}")
        return self._advance()

    def parse_program(self) -> DSLProgram:
        """解析完整公式程序（由分号分隔的 1..``MAX_STATEMENTS`` 条语句组成）。"""
        stmts: list[StmtNode] = []
        while self._peek().kind != "EOF":
            # 容忍多余的连续分号空语句
            while self._peek().kind == "SEMI":
                self._advance()
            if self._peek().kind == "EOF":
                break
            if len(stmts) >= MAX_STATEMENTS:
                raise DSLSecurityError(f"formula exceeds maximum {MAX_STATEMENTS} statements")
            stmts.append(self._parse_statement())
            if self._peek().kind == "SEMI":
                self._advance()
            elif self._peek().kind != "EOF":
                raise DSLSyntaxError(
                    f"expected ';' between statements, got {self._peek().value!r} at position {self._peek().pos}"
                )
        if not stmts:
            raise DSLSyntaxError("formula contains no statements")
        return DSLProgram(statements=tuple(stmts), variables=tuple(sorted(self._defined_vars)))

    def _parse_statement(self) -> StmtNode:
        """按首词元及前瞻第 2 词元分派解析 ``PLOT``、``SIGNAL`` 或赋值语句；禁止裸表达式调用。"""
        tok = self._peek()
        if tok.kind != "IDENT":
            raise DSLSyntaxError(f"statement must start with identifier, PLOT, or SIGNAL (got {tok.value!r} at {tok.pos})")
        upper = tok.value.upper()

        if upper == "PLOT" and self._peek(1).kind == "LPAREN":
            return self._parse_plot_stmt()
        if upper == "SIGNAL" and self._peek(1).kind == "LPAREN":
            return self._parse_signal_stmt()

        # 单目标或多目标解包赋值：IDENT [, IDENT ...] := expr
        if self._peek(1).kind in {"ASSIGN", "COMMA"}:
            return self._parse_assign_stmt()

        # 顶层独立函数调用：非白名单直接报安全异常，白名单则提示必须赋值或包裹进 PLOT/SIGNAL
        if self._peek(1).kind == "LPAREN":
            if upper not in WHITELISTED_FUNCTIONS:
                raise DSLSecurityError(f"function {tok.value!r} is not whitelisted (position {tok.pos})")
            raise DSLSyntaxError(
                f"standalone call {tok.value}(...) must be assigned to a variable or wrapped in PLOT(...)/SIGNAL(...)"
            )
        raise DSLSyntaxError(
            f"expected ':=' assignment after {tok.value!r} at position {self._peek(1).pos}"
        )

    def _parse_assign_stmt(self) -> AssignStmt:
        """解析赋值语句；右值表达式解析完成后才注册左值变量，避免自引用未定义变量。"""
        targets: list[str] = []
        while True:
            t = self._expect("IDENT")
            name = t.value.upper()
            # 禁止覆盖内置只读行情序列、保留关键字与白名单函数名
            if name in BUILTIN_SERIES or name in _KEYWORDS or name in WHITELISTED_FUNCTIONS:
                raise DSLSecurityError(f"cannot assign to reserved identifier {t.value!r} at position {t.pos}")
            targets.append(name)
            if self._peek().kind == "COMMA":
                self._advance()
                continue
            break
        self._expect("ASSIGN")
        expr = self._parse_or(depth=0)
        for name in targets:
            self._defined_vars.add(name)
        return AssignStmt(targets=tuple(targets), expr=expr)

    def _parse_plot_stmt(self) -> PlotStmt:
        """解析 ``PLOT(...)`` 绘图声明，静态校验 ``label`` / ``color`` / ``pane`` / ``kind`` 参数合法性。"""
        self._expect("IDENT")  # PLOT
        self._expect("LPAREN")
        args, kwargs = self._parse_call_args(depth=1)
        self._expect("RPAREN")

        if not args:
            raise DSLSyntaxError("PLOT requires at least 1 argument: PLOT(expr, \"label\", ...)")
        expr = args[0]
        kw_map = {k.lower(): v for k, v in kwargs}

        label_node = args[1] if len(args) >= 2 else kw_map.get("label")
        if label_node is None:
            label = "series"
        elif isinstance(label_node, StringNode):
            label = label_node.value
        else:
            raise DSLSyntaxError("PLOT label must be a string literal")

        color: str | None = None
        if "color" in kw_map:
            cnode = kw_map["color"]
            if not isinstance(cnode, StringNode):
                raise DSLSyntaxError("PLOT color must be a string literal")
            color = cnode.value.strip()

        pane_val = "main"
        if "pane" in kw_map:
            pnode = kw_map["pane"]
            if not isinstance(pnode, StringNode) or pnode.value.lower() not in {"main", "sub"}:
                raise DSLSyntaxError("PLOT pane must be 'main' or 'sub'")
            pane_val = pnode.value.lower()

        kind_val = "line"
        if "kind" in kw_map:
            knode = kw_map["kind"]
            if not isinstance(knode, StringNode) or knode.value.lower() not in {"line", "histogram"}:
                raise DSLSyntaxError("PLOT kind must be 'line' or 'histogram'")
            kind_val = knode.value.lower()

        allowed_kw = {"label", "color", "pane", "kind"}
        extra_kw = set(kw_map) - allowed_kw
        if extra_kw:
            raise DSLSyntaxError(f"unknown PLOT keyword argument(s): {sorted(extra_kw)}")

        return PlotStmt(
            expr=expr,
            label=label,
            color=color,
            pane=pane_val,  # type: ignore[arg-type]
            kind=kind_val,  # type: ignore[arg-type]
        )

    def _parse_signal_stmt(self) -> SignalStmt:
        """解析 ``SIGNAL(cond, "BUY"|"SELL", label=...)`` 交易信号声明。"""
        self._expect("IDENT")  # SIGNAL
        self._expect("LPAREN")
        args, kwargs = self._parse_call_args(depth=1)
        self._expect("RPAREN")

        if len(args) < 2:
            raise DSLSyntaxError("SIGNAL requires cond_expr and direction ('BUY'|'SELL')")
        cond = args[0]
        dir_node = args[1]
        if not isinstance(dir_node, StringNode) or dir_node.value.upper() not in {"BUY", "SELL"}:
            raise DSLSyntaxError("SIGNAL direction must be string literal 'BUY' or 'SELL'")
        direction: Literal["BUY", "SELL"] = "BUY" if dir_node.value.upper() == "BUY" else "SELL"

        kw_map = {k.lower(): v for k, v in kwargs}
        label_node = args[2] if len(args) >= 3 else kw_map.get("label")
        if label_node is None:
            label = direction
        elif isinstance(label_node, StringNode):
            label = label_node.value
        else:
            raise DSLSyntaxError("SIGNAL label must be a string literal")

        extra_kw = set(kw_map) - {"label"}
        if extra_kw:
            raise DSLSyntaxError(f"unknown SIGNAL keyword argument(s): {sorted(extra_kw)}")
        return SignalStmt(cond=cond, direction=direction, label=label)

    def _check_depth(self, depth: int) -> None:
        """强制检查表达式嵌套深度上限，阻止恶意构造极深括号/函数嵌套引发递归栈溢出。"""
        if depth > MAX_NESTING_DEPTH:
            raise DSLSecurityError(
                f"formula nesting depth {depth} exceeds maximum allowed {MAX_NESTING_DEPTH}"
            )

    def _parse_or(self, depth: int) -> ExprNode:
        """解析最低优先级的左结合逻辑或表达式：``and_expr (OR and_expr)*``。"""
        self._check_depth(depth)
        left = self._parse_and(depth)
        while self._peek().kind == "IDENT" and self._peek().value.upper() == "OR":
            self._advance()
            right = self._parse_and(depth)
            left = BinaryOpNode("OR", left, right)
        return left

    def _parse_and(self, depth: int) -> ExprNode:
        """解析左结合逻辑与表达式：``not_expr (AND not_expr)*``。"""
        self._check_depth(depth)
        left = self._parse_not(depth)
        while self._peek().kind == "IDENT" and self._peek().value.upper() == "AND":
            self._advance()
            right = self._parse_not(depth)
            left = BinaryOpNode("AND", left, right)
        return left

    def _parse_not(self, depth: int) -> ExprNode:
        """解析右结合逻辑非表达式：``NOT not_expr | comparison``。"""
        self._check_depth(depth)
        if self._peek().kind == "IDENT" and self._peek().value.upper() == "NOT":
            self._advance()
            return UnaryOpNode("NOT", self._parse_not(depth + 1))
        return self._parse_comparison(depth)

    def _parse_comparison(self, depth: int) -> ExprNode:
        """解析比较表达式：``add_expr ((> | >= | < | <= | == | !=) add_expr)*``。"""
        self._check_depth(depth)
        left = self._parse_add(depth)
        while self._peek().kind == "OP" and self._peek().value in {">", ">=", "<", "<=", "==", "!="}:
            op = self._advance().value
            right = self._parse_add(depth)
            left = BinaryOpNode(op, left, right)
        return left

    def _parse_add(self, depth: int) -> ExprNode:
        """解析左结合加减表达式：``mul_expr ((+ | -) mul_expr)*``。"""
        self._check_depth(depth)
        left = self._parse_mul(depth)
        while self._peek().kind == "OP" and self._peek().value in {"+", "-"}:
            op = self._advance().value
            right = self._parse_mul(depth)
            left = BinaryOpNode(op, left, right)
        return left

    def _parse_mul(self, depth: int) -> ExprNode:
        """解析左结合乘除表达式：``unary_expr ((* | /) unary_expr)*``。"""
        self._check_depth(depth)
        left = self._parse_unary(depth)
        while self._peek().kind == "OP" and self._peek().value in {"*", "/"}:
            op = self._advance().value
            right = self._parse_unary(depth)
            left = BinaryOpNode(op, left, right)
        return left

    def _parse_unary(self, depth: int) -> ExprNode:
        """解析右结合一元正负号表达式：``(+ | -) unary_expr | primary``。"""
        self._check_depth(depth)
        if self._peek().kind == "OP" and self._peek().value in {"+", "-"}:
            op = self._advance().value
            return UnaryOpNode(op, self._parse_unary(depth + 1))
        return self._parse_primary(depth)

    def _parse_call_args(self, depth: int) -> tuple[tuple[ExprNode, ...], tuple[tuple[str, ExprNode], ...]]:
        """解析函数/指令调用参数列表，强制位置参数在前、关键字参数（``key=expr``）在后。"""
        self._check_depth(depth)
        args: list[ExprNode] = []
        kwargs: list[tuple[str, ExprNode]] = []
        if self._peek().kind == "RPAREN":
            return (), ()
        while True:
            if (
                self._peek().kind == "IDENT"
                and self._peek(1).kind == "OP"
                and self._peek(1).value == "="
            ):
                k = self._advance().value.lower()
                self._advance()  # 消耗 '='
                v = self._parse_or(depth)
                kwargs.append((k, v))
            else:
                if kwargs:
                    raise DSLSyntaxError("positional argument cannot follow keyword argument")
                args.append(self._parse_or(depth))
            if self._peek().kind == "COMMA":
                self._advance()
                continue
            break
        return tuple(args), tuple(kwargs)

    def _parse_primary(self, depth: int) -> ExprNode:
        """解析原子表达式：字面量、括号分组、白名单函数调用及已声明变量/内置序列引用。"""
        self._check_depth(depth)
        tok = self._peek()

        if tok.kind == "NUMBER":
            self._advance()
            return NumberNode(float(tok.value))

        if tok.kind == "STRING":
            self._advance()
            return StringNode(tok.value)

        if tok.kind == "LPAREN":
            self._advance()
            inner = self._parse_or(depth + 1)
            self._expect("RPAREN")
            return inner

        if tok.kind == "IDENT":
            ident = self._advance()
            upper = ident.value.upper()
            if upper == "TRUE":
                return BoolNode(True)
            if upper == "FALSE":
                return BoolNode(False)

            # 函数调用：强制白名单校验，任何未登记标识符+括号直接触发 DSLSecurityError
            if self._peek().kind == "LPAREN":
                if upper not in WHITELISTED_FUNCTIONS:
                    raise DSLSecurityError(
                        f"function {ident.value!r} is not in DSL whitelist (position {ident.pos})"
                    )
                self._advance()  # 消耗 '('
                args, kwargs = self._parse_call_args(depth + 1)
                self._expect("RPAREN")
                return CallNode(func=upper, args=args, kwargs=kwargs)

            # 变量引用：仅放行内置只读序列或此前语句已声明的用户变量
            if upper in BUILTIN_SERIES or upper in self._defined_vars:
                return IdentNode(upper)

            raise DSLSecurityError(
                f"unknown identifier {ident.value!r} at position {ident.pos}; "
                f"must be built-in {sorted(BUILTIN_SERIES)} or previously assigned variable"
            )

        raise DSLSyntaxError(f"unexpected token {tok.kind}({tok.value!r}) at position {tok.pos}")


def parse_dsl(formula: str) -> DSLProgram:
    """词法分析 + 递归下降语法解析与白名单安全校验（零动态代码执行、零 Python ast 模块）。"""
    tokens = tokenize_dsl(formula)
    return _DSLParser(tokens).parse_program()


# ----------------------------------------------------------------------
# 3. 序列数学函数库（纯 Python、严格因果、空值安全）
# ----------------------------------------------------------------------

Series = list[float | None]
MultiSeries = dict[str, Series]
EvalValue = Series | MultiSeries | float | str


def _to_float(val: Any) -> float | None:
    """安全转为有限浮点数；``None`` / 空串 / ``NaN`` / ``±Inf`` 一律归一化为 ``None``。"""
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if (f != f or math.isinf(f)) else f
    except (TypeError, ValueError):
        return None


def _as_series(val: EvalValue, n: int) -> Series:
    """将求值结果广播或提取为长度为 ``n`` 的单通道数值序列。

    规则：
        - 标量自动广播为长度为 ``n`` 的常量序列；
        - 多通道字典（如 ``BOLL``/``MACD``）未解包直接参与运算时，默认取主通道 ``mid`` 或 ``dif``。
    """
    if isinstance(val, list):
        return val
    if isinstance(val, dict):
        # 多通道指标默认主通道（BOLL 取 mid，MACD 取 dif）
        for key in ("mid", "dif"):
            if key in val:
                return val[key]
        return next(iter(val.values()))
    if isinstance(val, (int, float)):
        return [float(val)] * n
    raise DSLSyntaxError(f"expected numeric series, got {type(val).__name__}")


def _as_int_scalar(val: EvalValue, name: str, *, min_val: int = 0, max_val: int = MAX_WINDOW_PERIOD) -> int:
    """校验常量整数参数并强制执行安全边界 ``[min_val, max_val]``，防负周期（未来引用）与超大窗口攻击。"""
    if isinstance(val, (int, float)):
        iv = int(round(val))
    else:
        raise DSLSyntaxError(f"parameter {name!r} must be a constant integer")
    if iv < min_val or iv > max_val:
        raise DSLSecurityError(f"parameter {name!r}={iv} out of allowed bounds [{min_val}, {max_val}]")
    return iv


def _as_float_scalar(val: EvalValue, name: str) -> float:
    """校验并提取常量浮点参数。"""
    if isinstance(val, (int, float)):
        return float(val)
    raise DSLSyntaxError(f"parameter {name!r} must be a constant number")


def _truthy(v: float | None) -> bool:
    """DSL 布尔真值约定：非 ``None`` 且非 ``0.0`` 视为真。"""
    return v is not None and v != 0.0


def _fn_ma(x: Series, length: int) -> Series:
    """严格满窗简单移动平均 ``MA(X, N)``；窗口内含任意空值时输出 ``None``。"""
    out: Series = [None] * len(x)
    for i in range(length - 1, len(x)):
        win = x[i - length + 1 : i + 1]
        if any(v is None for v in win):
            continue
        out[i] = sum(float(v) for v in win if v is not None) / length
    return out


def _fn_ema(x: Series, length: int) -> Series:
    """指数移动平均 ``EMA(X, N)``（``alpha = 2 / (N + 1)``），首个非空值作为递推起点。"""
    alpha = 2.0 / (length + 1.0)
    out: Series = [None] * len(x)
    prev: float | None = None
    for i, v in enumerate(x):
        if v is None:
            continue
        prev = v if prev is None else (alpha * v + (1.0 - alpha) * prev)
        out[i] = prev
    return out


def _fn_sma_cn(x: Series, n: int, m: float) -> Series:
    """TDX/通达信加权移动平均 ``SMA(X, N, M)``：``Y[i] = (M * X[i] + (N - M) * Y[i-1]) / N``。"""
    if m <= 0 or m > n:
        raise DSLSyntaxError(f"SMA requires 0 < m <= n, got n={n}, m={m}")
    out: Series = [None] * len(x)
    prev: float | None = None
    for i, v in enumerate(x):
        if v is None:
            continue
        prev = v if prev is None else (m * v + (n - m) * prev) / n
        out[i] = prev
    return out


def _fn_ref(x: Series, n: int) -> Series:
    """严格因果向后引用 ``REF(X, N)``（返回 ``N`` 根之前的数值，``n >= 0`` 杜绝前视未来）。"""
    if n == 0:
        return list(x)
    out: Series = [None] * len(x)
    for i in range(n, len(x)):
        out[i] = x[i - n]
    return out


def _fn_hhv(x: Series, n: int) -> Series:
    """滚动最高值 ``HHV(X, N)``；当 ``n == 0`` 时退化为自序列起始至今的累计历史最高值。"""
    out: Series = [None] * len(x)
    for i in range(len(x)):
        start = 0 if n == 0 else max(0, i - n + 1)
        vals = [v for v in x[start : i + 1] if v is not None]
        if vals and (n == 0 or i >= n - 1):
            out[i] = max(vals)
    return out


def _fn_llv(x: Series, n: int) -> Series:
    """滚动最低值 ``LLV(X, N)``；当 ``n == 0`` 时退化为自序列起始至今的累计历史最低值。"""
    out: Series = [None] * len(x)
    for i in range(len(x)):
        start = 0 if n == 0 else max(0, i - n + 1)
        vals = [v for v in x[start : i + 1] if v is not None]
        if vals and (n == 0 or i >= n - 1):
            out[i] = min(vals)
    return out


def _fn_std(x: Series, n: int) -> Series:
    """滚动总体标准差 ``STD(X, N)``（分母 ``n`` 与布林带口径对齐，``max(var, 0.0)`` 防浮点负方差）。"""
    out: Series = [None] * len(x)
    for i in range(n - 1, len(x)):
        win = x[i - n + 1 : i + 1]
        if any(v is None for v in win):
            continue
        nums = [float(v) for v in win if v is not None]
        mean = sum(nums) / n
        var = sum((v - mean) ** 2 for v in nums) / n
        out[i] = math.sqrt(max(var, 0.0))
    return out


def _fn_atr(highs: Series, lows: Series, closes: Series, n: int) -> Series:
    """Wilder RMA 平滑平均真实波幅 ``ATR(N)``（首个种子取前 ``n`` 根 TR 均值，后续递推）。"""
    tr: Series = [None] * len(closes)
    for i in range(len(closes)):
        h, lo = highs[i], lows[i]
        pc = closes[i - 1] if i > 0 else None
        if h is not None and lo is not None:
            tr[i] = max(h - lo, abs(h - pc), abs(lo - pc)) if (pc is not None and pc > 0) else (h - lo)
    out: Series = [None] * len(closes)
    seed: list[float] = []
    rma: float | None = None
    for i, v in enumerate(tr):
        if v is None:
            continue
        if rma is None:
            seed.append(v)
            if len(seed) == n:
                rma = sum(seed) / n
                out[i] = rma
        else:
            rma = (rma * (n - 1) + v) / n
            out[i] = rma
    return out


def _fn_rsi(x: Series, n: int) -> Series:
    """相对强弱指标 ``RSI(X, N)``：采用通达信 ``SMA(..., N, 1)`` 平滑涨跌幅；零波动时输出中性值 ``50.0``。"""
    gains: Series = [None] * len(x)
    losses: Series = [None] * len(x)
    for i in range(1, len(x)):
        if x[i] is not None and x[i - 1] is not None:
            diff = float(x[i]) - float(x[i - 1])
            gains[i] = max(diff, 0.0)
            losses[i] = max(-diff, 0.0)
    avg_g = _fn_sma_cn(gains, n, 1.0)
    avg_l = _fn_sma_cn(losses, n, 1.0)
    out: Series = [None] * len(x)
    for i in range(len(x)):
        g, lo = avg_g[i], avg_l[i]
        if g is None or lo is None:
            continue
        denom = g + lo
        out[i] = 100.0 * g / denom if denom > 0 else 50.0
    return out


def _fn_macd(x: Series, fast: int, slow: int, sig: int) -> MultiSeries:
    """A 股标准 MACD 三通道 ``{"dif", "dea", "hist"}``（其中红绿柱 ``hist = 2 * (DIF - DEA)``）。"""
    ema_f = _fn_ema(x, fast)
    ema_s = _fn_ema(x, slow)
    dif: Series = [
        (f - s) if (f is not None and s is not None) else None
        for f, s in zip(ema_f, ema_s, strict=True)
    ]
    dea = _fn_ema(dif, sig)
    hist: Series = [
        2.0 * (d - e) if (d is not None and e is not None) else None
        for d, e in zip(dif, dea, strict=True)
    ]
    return {"dif": dif, "dea": dea, "hist": hist}


def _fn_boll(x: Series, n: int, k: float) -> MultiSeries:
    """布林带三通道 ``{"upper", "mid", "lower"}``，支持 ``UP, MID, LO := BOLL(C, 20, 2.0)`` 解包赋值。"""
    mid = _fn_ma(x, n)
    sd = _fn_std(x, n)
    up: Series = [
        (m + k * s) if (m is not None and s is not None) else None
        for m, s in zip(mid, sd, strict=True)
    ]
    lo: Series = [
        (m - k * s) if (m is not None and s is not None) else None
        for m, s in zip(mid, sd, strict=True)
    ]
    return {"upper": up, "mid": mid, "lower": lo}


def _fn_cross(a: Series, b: Series) -> Series:
    """上穿（金叉）判定 ``CROSS(A, B)``：前一根 ``A <= B`` 且当根 ``A > B`` 时输出 ``1.0``，否则 ``0.0``。"""
    out: Series = [0.0] * len(a)
    for i in range(1, len(a)):
        a0, b0, a1, b1 = a[i - 1], b[i - 1], a[i], b[i]
        if a0 is not None and b0 is not None and a1 is not None and b1 is not None:
            if a0 <= b0 and a1 > b1:
                out[i] = 1.0
    return out


def _fn_count(cond: Series, n: int) -> Series:
    """统计最近 ``N`` 根（含当前）条件成立次数 ``COUNT(COND, N)``；``n == 0`` 表示自起点累计计数。"""
    out: Series = [0.0] * len(cond)
    running = 0
    for i in range(len(cond)):
        if n == 0:
            if _truthy(cond[i]):
                running += 1
            out[i] = float(running)
        else:
            start = max(0, i - n + 1)
            out[i] = float(sum(1 for v in cond[start : i + 1] if _truthy(v)))
    return out


def _fn_barslast(cond: Series) -> Series:
    """距上一次条件成立至今的 K 线根数 ``BARSLAST(COND)``（当根成立返回 ``0.0``，从未成立返回 ``None``）。"""
    out: Series = [None] * len(cond)
    last_idx: int | None = None
    for i, v in enumerate(cond):
        if _truthy(v):
            last_idx = i
            out[i] = 0.0
        elif last_idx is not None:
            out[i] = float(i - last_idx)
    return out


def _round_series(s: Series) -> Series:
    """统一将输出绘图序列保留 4 位小数，减少 JSON 体积并保持前端展示整洁。"""
    return [round(v, 4) if v is not None else None for v in s]


def _latest_of_dict(series_map: MultiSeries) -> dict[str, float | None]:
    """提取多通道序列字典中各通道最后一个非空数值，供图例与状态栏展示。"""
    latest: dict[str, float | None] = {}
    for k, vals in series_map.items():
        found = None
        for v in reversed(vals):
            if v is not None:
                found = v
                break
        latest[k] = found
    return latest


def _extract_builtin_env(bars: Sequence[Mapping[str, Any]]) -> dict[str, Series]:
    """从输入 K 线序列构建全部 9 个内置只读序列（``O/H/L/C/V/AMT/AMP/TR/TRF``）。

    若行情缺少预计算的 ``amplitude_pct``，自动按 ``(H - L) / 昨收 * 100%`` 因果补算 ``AMP``。
    """
    n = len(bars)
    opens: Series = [_to_float(b.get("open")) for b in bars]
    highs: Series = [_to_float(b.get("high")) for b in bars]
    lows: Series = [_to_float(b.get("low")) for b in bars]
    closes: Series = [_to_float(b.get("close")) for b in bars]
    vols: Series = [_to_float(b.get("vol") if b.get("vol") is not None else b.get("volume")) for b in bars]
    amts: Series = [
        _to_float(b.get("amount_yuan") if b.get("amount_yuan") is not None else b.get("amount"))
        for b in bars
    ]
    trs: Series = [_to_float(b.get("turnover_rate")) for b in bars]
    trfs: Series = [_to_float(b.get("turnover_rate_f")) for b in bars]

    amps: Series = [None] * n
    for i, b in enumerate(bars):
        ex = _to_float(b.get("amplitude_pct"))
        if ex is not None:
            amps[i] = ex
        else:
            h, lo = highs[i], lows[i]
            pc = _to_float(b.get("pre_close")) or (closes[i - 1] if i > 0 else opens[i])
            if h is not None and lo is not None and pc is not None and pc > 0:
                amps[i] = (h - lo) / pc * 100.0

    return {
        "O": opens,
        "H": highs,
        "L": lows,
        "C": closes,
        "V": vols,
        "AMT": amts,
        "AMP": amps,
        "TR": trs,
        "TRF": trfs,
    }


class _DSLEvaluator:
    """受限 DSL 语法树解释求值器（在单次运行环境 ``_env`` 内按语句顺序执行）。"""

    def __init__(self, bars: Sequence[Mapping[str, Any]]) -> None:
        self._bars = bars
        self._n = len(bars)
        self._builtins = _extract_builtin_env(bars)
        # 运行期符号表初始化为内置行情序列副本，后续用户变量赋值写入同一命名空间
        self._env: dict[str, EvalValue] = dict(self._builtins)

    def eval_expr(self, node: ExprNode) -> EvalValue:
        """递归求值单个表达式节点，支持标量常数、逐元素序列运算与白名单函数调用。"""
        if isinstance(node, NumberNode):
            return node.value
        if isinstance(node, StringNode):
            return node.value
        if isinstance(node, BoolNode):
            return 1.0 if node.value else 0.0
        if isinstance(node, IdentNode):
            return self._env[node.name]

        if isinstance(node, UnaryOpNode):
            val = self.eval_expr(node.operand)
            if isinstance(val, (int, float)):
                if node.op == "+":
                    return float(val)
                if node.op == "-":
                    return -float(val)
                if node.op == "NOT":
                    return 0.0 if val != 0.0 else 1.0
            s = _as_series(val, self._n)
            if node.op == "+":
                return list(s)
            if node.op == "-":
                return [-v if v is not None else None for v in s]
            if node.op == "NOT":
                return [0.0 if _truthy(v) else 1.0 for v in s]
            raise DSLSyntaxError(f"unsupported unary op: {node.op}")

        if isinstance(node, BinaryOpNode):
            lv = self.eval_expr(node.left)
            rv = self.eval_expr(node.right)
            # 两端均为纯标量时走标量快路径（保留常量形态供 MA/EMA 等窗口参数消费）
            if isinstance(lv, (int, float)) and isinstance(rv, (int, float)):
                return self._scalar_binop(node.op, float(lv), float(rv))
            ls = _as_series(lv, self._n)
            rs = _as_series(rv, self._n)
            return self._series_binop(node.op, ls, rs)

        if isinstance(node, CallNode):
            return self._eval_call(node)

        raise DSLSyntaxError(f"unsupported AST node: {type(node).__name__}")

    @staticmethod
    def _scalar_binop(op: str, a: float, b: float) -> float:
        """执行纯标量二元运算；浮点等值判定引入 ``1e-12`` 容差，除零安全返回 ``0.0``。"""
        if op == "+":
            return a + b
        if op == "-":
            return a - b
        if op == "*":
            return a * b
        if op == "/":
            return a / b if b != 0.0 else 0.0
        if op == ">":
            return 1.0 if a > b else 0.0
        if op == ">=":
            return 1.0 if a >= b else 0.0
        if op == "<":
            return 1.0 if a < b else 0.0
        if op == "<=":
            return 1.0 if a <= b else 0.0
        if op == "==":
            return 1.0 if abs(a - b) <= 1e-12 else 0.0
        if op == "!=":
            return 1.0 if abs(a - b) > 1e-12 else 0.0
        if op == "AND":
            return 1.0 if (a != 0.0 and b != 0.0) else 0.0
        if op == "OR":
            return 1.0 if (a != 0.0 or b != 0.0) else 0.0
        raise DSLSyntaxError(f"unsupported binary op: {op}")

    def _series_binop(self, op: str, ls: Series, rs: Series) -> Series:
        """执行逐 K 线对齐的序列二元运算（空值安全：逻辑/比较遇 ``None`` 输出 ``0.0``，算术输出 ``None``）。"""
        out: Series = [None] * self._n
        for i in range(self._n):
            a, b = ls[i], rs[i]
            if op == "AND":
                out[i] = 1.0 if (_truthy(a) and _truthy(b)) else 0.0
                continue
            if op == "OR":
                out[i] = 1.0 if (_truthy(a) or _truthy(b)) else 0.0
                continue
            if a is None or b is None:
                out[i] = 0.0 if op in {">", ">=", "<", "<=", "==", "!="} else None
                continue
            if op == "/":
                # 序列除法在分母接近 0 时返回 None 而非抛 ZeroDivisionError
                out[i] = (a / b) if abs(b) > 1e-12 else None
            else:
                out[i] = self._scalar_binop(op, a, b)
        return out

    def _eval_call(self, node: CallNode) -> EvalValue:
        """派发执行白名单内置函数，并在运行期再次兜底检查参数个数、类型与窗口上下界。"""
        fn = node.func
        args = [self.eval_expr(a) for a in node.args]
        kw = {k: self.eval_expr(v) for k, v in node.kwargs}
        n = self._n

        if fn == "MA":
            if len(args) != 2:
                raise DSLSyntaxError("MA(x, n) requires 2 arguments")
            return _fn_ma(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=1))

        if fn == "EMA":
            if len(args) != 2:
                raise DSLSyntaxError("EMA(x, n) requires 2 arguments")
            return _fn_ema(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=1))

        if fn == "SMA":
            if len(args) not in {2, 3}:
                raise DSLSyntaxError("SMA(x, n, m=1) requires 2 or 3 arguments")
            period = _as_int_scalar(args[1], "n", min_val=1)
            weight = _as_float_scalar(args[2], "m") if len(args) == 3 else 1.0
            return _fn_sma_cn(_as_series(args[0], n), period, weight)

        if fn == "REF":
            if len(args) != 2:
                raise DSLSyntaxError("REF(x, n) requires 2 arguments")
            return _fn_ref(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=0))

        if fn == "HHV":
            if len(args) != 2:
                raise DSLSyntaxError("HHV(x, n) requires 2 arguments")
            return _fn_hhv(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=0))

        if fn == "LLV":
            if len(args) != 2:
                raise DSLSyntaxError("LLV(x, n) requires 2 arguments")
            return _fn_llv(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=0))

        if fn == "STD":
            if len(args) != 2:
                raise DSLSyntaxError("STD(x, n) requires 2 arguments")
            return _fn_std(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=2))

        if fn == "ATR":
            if len(args) > 1:
                raise DSLSyntaxError("ATR(n=14) accepts at most 1 argument")
            period_val = args[0] if args else kw.get("n", 14)
            period = _as_int_scalar(period_val, "n", min_val=1)
            return _fn_atr(self._builtins["H"], self._builtins["L"], self._builtins["C"], period)

        if fn == "RSI":
            # 兼容单参简写 RSI(14)（默认作用于收盘价 C）与双参完整写法 RSI(X, 14)
            if len(args) == 1 and isinstance(args[0], (int, float)):
                return _fn_rsi(self._builtins["C"], _as_int_scalar(args[0], "n", min_val=1))
            if len(args) != 2:
                raise DSLSyntaxError("RSI(x, n) requires 2 arguments (or RSI(n))")
            return _fn_rsi(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=1))

        if fn == "MACD":
            x_series = _as_series(args[0], n) if len(args) >= 1 else self._builtins["C"]
            fast = _as_int_scalar(args[1] if len(args) >= 2 else kw.get("fast", 12), "fast", min_val=1)
            slow = _as_int_scalar(args[2] if len(args) >= 3 else kw.get("slow", 26), "slow", min_val=1)
            sig = _as_int_scalar(args[3] if len(args) >= 4 else kw.get("sig", 9), "sig", min_val=1)
            return _fn_macd(x_series, fast, slow, sig)

        if fn == "BOLL":
            x_series = _as_series(args[0], n) if len(args) >= 1 else self._builtins["C"]
            period = _as_int_scalar(args[1] if len(args) >= 2 else kw.get("n", 20), "n", min_val=2)
            mult = _as_float_scalar(args[2] if len(args) >= 3 else kw.get("k", 2.0), "k")
            return _fn_boll(x_series, period, mult)

        if fn == "CROSS":
            if len(args) != 2:
                raise DSLSyntaxError("CROSS(a, b) requires 2 arguments")
            return _fn_cross(_as_series(args[0], n), _as_series(args[1], n))

        if fn == "COUNT":
            if len(args) != 2:
                raise DSLSyntaxError("COUNT(cond, n) requires 2 arguments")
            return _fn_count(_as_series(args[0], n), _as_int_scalar(args[1], "n", min_val=0))

        if fn == "BARSLAST":
            if len(args) != 1:
                raise DSLSyntaxError("BARSLAST(cond) requires 1 argument")
            return _fn_barslast(_as_series(args[0], n))

        if fn == "IF":
            if len(args) != 3:
                raise DSLSyntaxError("IF(cond, a, b) requires 3 arguments")
            cond_s = _as_series(args[0], n)
            a_s = _as_series(args[1], n)
            b_s = _as_series(args[2], n)
            return [a_s[i] if _truthy(cond_s[i]) else b_s[i] for i in range(n)]

        if fn == "ABS":
            if len(args) != 1:
                raise DSLSyntaxError("ABS(x) requires 1 argument")
            if isinstance(args[0], (int, float)):
                return abs(float(args[0]))
            s = _as_series(args[0], n)
            return [abs(v) if v is not None else None for v in s]

        if fn in {"MAX", "MIN"}:
            if len(args) != 2:
                raise DSLSyntaxError(f"{fn}(a, b) requires 2 arguments")
            a_s = _as_series(args[0], n)
            b_s = _as_series(args[1], n)
            chooser = max if fn == "MAX" else min
            return [
                chooser(a, b) if (a is not None and b is not None) else None
                for a, b in zip(a_s, b_s, strict=True)
            ]

        raise DSLSecurityError(f"function {fn!r} is not whitelisted")

    def execute(self, program: DSLProgram) -> dict[str, Any]:
        """顺序执行已编译的 ``DSLProgram``，组装标准绘图与实时信号输出字典。"""
        times = [
            b.get("datetime") or b.get("trade_date") or b.get("time") or idx
            for idx, b in enumerate(self._bars)
        ]
        closes = self._builtins["C"]
        overlays: list[dict[str, Any]] = []
        panes: list[dict[str, Any]] = []
        markers: list[dict[str, Any]] = []
        signals: list[dict[str, Any]] = []
        plot_idx = 0

        for stmt in program.statements:
            if isinstance(stmt, AssignStmt):
                val = self.eval_expr(stmt.expr)
                if len(stmt.targets) == 1:
                    self._env[stmt.targets[0]] = val
                else:
                    # 多目标解包赋值（如 UP, MID, LO := BOLL(...)）：要求右值为同长度多通道字典
                    if not isinstance(val, dict):
                        raise DSLSyntaxError(
                            f"cannot unpack single series into {len(stmt.targets)} targets {stmt.targets}"
                        )
                    ordered_vals = list(val.values())
                    if len(ordered_vals) != len(stmt.targets):
                        raise DSLSyntaxError(
                            f"unpack mismatch: expected {len(ordered_vals)} targets, got {len(stmt.targets)}"
                        )
                    for tgt, series_val in zip(stmt.targets, ordered_vals, strict=True):
                        self._env[tgt] = series_val

            elif isinstance(stmt, PlotStmt):
                plot_idx += 1
                val = self.eval_expr(stmt.expr)
                color = stmt.color or _PLOT_COLORS[(plot_idx - 1) % len(_PLOT_COLORS)]
                if isinstance(val, dict):
                    series_map = {k: _round_series(v) for k, v in val.items()}
                    # 若通道键恰好为 upper/mid/lower，标记为 BOLL 以便图表渲染器自动绘制半透明通道带
                    template_tag = "BOLL" if set(series_map) == {"upper", "mid", "lower"} else "DSL"
                else:
                    series_map = {stmt.label or f"s{plot_idx}": _round_series(_as_series(val, self._n))}
                    template_tag = "DSL"

                entry = {
                    "instance_id": f"dsl_plot_{plot_idx}",
                    "template_id": template_tag,
                    "label": stmt.label,
                    "pane": stmt.pane,
                    "kind": stmt.kind,
                    "style": {"color": color, "kind": stmt.kind, "line_width": 1.25},
                    "visible": True,
                    "series": series_map,
                    "latest": _latest_of_dict(series_map),
                }
                if stmt.pane == "main":
                    overlays.append(entry)
                else:
                    panes.append(entry)

            elif isinstance(stmt, SignalStmt):
                # 同时产出前端 K 线标注（markers）与结构化信号（signals，带 is_latest 供收线警报调度消费）
                cond_s = _as_series(self.eval_expr(stmt.cond), self._n)
                for i, v in enumerate(cond_s):
                    if not _truthy(v):
                        continue
                    price = round(closes[i], 4) if closes[i] is not None else None
                    is_buy = stmt.direction == "BUY"
                    markers.append(
                        {
                            "index": i,
                            "time": times[i],
                            "direction": stmt.direction,
                            "label": stmt.label,
                            "position": "belowBar" if is_buy else "aboveBar",
                            "color": "#ef5350" if is_buy else "#26a69a",
                            "price": price,
                        }
                    )
                    signals.append(
                        {
                            "index": i,
                            "time": times[i],
                            "trade_date": str(self._bars[i].get("trade_date") or ""),
                            "direction": stmt.direction,
                            "label": stmt.label,
                            "price": price,
                            "is_latest": i == (self._n - 1),
                        }
                    )

        return {
            "count": self._n,
            "times": times,
            "overlays": overlays,
            "panes": panes,
            "markers": markers,
            "signals": signals,
            "variables": list(program.variables),
        }


def evaluate_dsl(formula: str, bars: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """安全解析并执行受限指标公式 DSL，输出与 ``compute_indicators`` 完全兼容的绘图与信号协议。"""
    program = parse_dsl(formula)
    return _DSLEvaluator(bars).execute(program)


def _strip_code_fence(text: str) -> str:
    """剥离 LLM 回复中可能附带的 Markdown 代码围栏（`` ```...``` ``），还原纯净公式文本。"""
    cleaned = text.strip()
    m = _CODE_FENCE_RE.match(cleaned)
    if m:
        return m.group(1).strip()
    if cleaned.startswith("```"):
        lines = cleaned.splitlines()
        if len(lines) >= 2 and lines[-1].strip().startswith("```"):
            return "\n".join(lines[1:-1]).strip()
    return cleaned


def translate_formula_to_dsl(
    source_formula: str,
    llm_router: Any,
    *,
    source_lang: str = "auto",
) -> dict[str, Any]:
    """调用 ``chat_llm`` 将 Pine Script / 通达信公式转译为 ``bigb_stock`` 受限 DSL，并强制过 ``parse_dsl`` 校验。

    安全保障：
        即便 LLM 输出被提示词注入或包含非法语法，最终也必须通过 ``parse_dsl`` 的白名单词法与递归下降
        安全校验，校验不通过时返回 ``{"dsl": ..., "valid": False, "error": ...}`` 而绝不直接执行。

    Args:
        source_formula: 待转译的外部指标源码。
        llm_router: 提供 ``chat(messages, system_prompt=...)`` 接口的 LLM 路由器。
        source_lang: 源公式语言提示（如 ``"pine"``、``"tdx"``、``"ths"`` 或 ``"auto"``）。

    Returns:
        包含转译结果 ``dsl``、编译校验布尔标记 ``valid`` 与错误信息 ``error`` 的字典。
    """
    src = str(source_formula or "").strip()
    if not src:
        return {"dsl": "", "valid": False, "error": "source_formula must not be empty"}

    system_prompt = (
        "你是量化公式编译器，负责把 TradingView Pine Script 或通达信/同花顺指标公式"
        "精确转译为 bigb_stock 受限公式 DSL。只输出纯 DSL 代码，不要解释，不要 markdown 代码块。\n"
        f"内置只读序列: {', '.join(sorted(BUILTIN_SERIES))}\n"
        f"白名单函数: {', '.join(sorted(WHITELISTED_FUNCTIONS))}\n"
        "语法:\n"
        "- 变量赋值: IDENT := expr; （BOLL/MACD 支持多值解包，如 up, mid, lo := BOLL(C, 20, 2.0); 不可覆盖内置序列 O/H/L/C/V/AMT/AMP/TR/TRF）\n"
        "- 绘图语句: PLOT(expr, \"标签\", color=\"#2962ff\", pane=\"main\"|\"sub\", kind=\"line\"|\"histogram\");\n"
        "- 信号语句: SIGNAL(cond_expr, \"BUY\"|\"SELL\", label=\"触发名\");\n"
        "严禁出现属性点号(.)、中括号([])、自定义函数或任何非白名单调用。"
    )
    user_prompt = f"源语言: {source_lang}\n源公式:\n{src}\n\n请输出合规的 bigb_stock DSL："

    try:
        resp = llm_router.chat(
            [{"role": "user", "content": user_prompt}],
            system_prompt=system_prompt,
        )
        dsl_text = _strip_code_fence(getattr(resp, "text", str(resp)))
    except Exception as exc:
        return {"dsl": "", "valid": False, "error": f"LLM translation failed: {exc}"}

    # 强制经过编译期安全校验，确保产物 100% 合规可安全执行
    try:
        parse_dsl(dsl_text)
        return {"dsl": dsl_text, "valid": True, "error": None}
    except DSLError as exc:
        return {"dsl": dsl_text, "valid": False, "error": str(exc)}
