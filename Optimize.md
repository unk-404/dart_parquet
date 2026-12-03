# Blit、Dart 压缩库与 Parquet 的优化及 v3 API 方案

本文是设计提案。第一部分记录已复现的行为、性能基线和优化顺序，第二部分设计下一代公共 API。代码示例使用拟议的 v3 名称。原始分析之后的实施情况与测量见第 11 节。

## 1. 分析版本和测量边界

| 工作目录 | 源码快照 | 分析基线 |
|---|---|---|
| `blit/` | [9324297](https://github.com/unk-404/dart_blit/tree/9324297) | 0.2.2 |
| `parquet/` | [cc9b2cd](https://github.com/unk-404/dart_parquet/tree/cc9b2cd) | 0.2.1，本地 pub 解析的 Blit 是 **0.2.1** |
| `brotli_neo/` | [de22037](https://github.com/unk-404/dart_brotli/tree/de22037) | [0.2.0](https://pub.dev/packages/brotli_neo/versions/0.2.0) |
| `lzo_neo/` | [d95c64b](https://github.com/unk-404/dart_lzo/tree/d95c64b) | [0.2.2](https://pub.dev/packages/lzo_neo/versions/0.2.2) |
| `zstd_neo/` | [9d41763](https://github.com/unk-404/dart_zstd/tree/9d41763) | [0.2.0](https://pub.dev/packages/zstd_neo/versions/0.2.0) |
| `snappy_neo/` | [2425780](https://github.com/unk-404/dart_snappy/tree/2425780) | [0.2.2](https://pub.dev/packages/snappy_neo/versions/0.2.2) |

四个 codec 的本地 `lib/` 与解析到的发布版核对过。Windows x64、Dart 3.13.7 上，Parquet 的 VM unit、integration、interop 基线为 899 项通过、2 项跳过。Blit 选取的 bytes、fuzz、allocator、unsafe、异步 I/O 和 Windows 后端测试有 71 项通过。以下 Chrome 验证是独立实验。Linux、冷盘、移动设备与 dart2wasm 的吞吐仍待测。

### 1.1 已测结果

| 负载 | 对照结果 | 可以据此做的决定 |
|---|---|---|
| AOT，Blit 复制约 1 MiB 的子区间 64 次 | 当前 `Bytes.copyOf` 25.541 ms；保持独立所有权、单次复制 12.080 ms | 去掉 `sublist` 后第二次复制。 |
| AOT，在 1 MiB 视图的前 64 B 搜不到目标值 | 当前约 505 µs/次；只查指定区间约 31 ns/次 | `Bytes.indexOf` 应在 `end` 处终止搜索。该比值随视图与搜索区间的比例而变。 |
| Blit 初始容量 1,024 B，每轮写 1 B、保留 freeze 快照并 clear | 12 轮后容量 2,097,152 B，旧快照内容均正确 | 将脱离共享与容量增长拆开。 |
| `flat_snappy.parquet`，第一组投影 i64 | 返回 25,000 行与只取 1 行都读取 147,849 B。另一份带页索引的 fixture，取 1 行和 1,000 行同读 5,306 B | `maxRows` 目前不能减少该列块的读取量。 |
| 同一 10 万行、4 组的内存 Snappy 文件，AOT | 整表 1/4 worker 分别为 12.360/6.935 ms；单列 i64 为 2.906/2.574 ms | 用投影后工作量选并行度，分别报告窄投影和宽扫描。 |
| 25,000 个 required FLOAT，仓库 JIT 开销基准 | 完整写入中位 715.7 µs；单独 Snappy 编码 24.3 µs | 先查装箱、统计和组页。二者独立计时，不能把差额精确归到某一函数。 |
| Brotli 真实文件 44 个页体，JIT，仅解压 | 输入 775,106 B、输出 3,875,864 B。compat V1 44.841 ms；V2 精确大小 `decodeInto` 24.000 ms。逐字节相同 | 读端先验证接入 V2，当前页体实验为 1.87×。 |
| 同 44 段原始内容，同 Q5，JIT，仅重压 | V1 342.371 ms、839,628 B；V2 97.229 ms、1,106,219 B。两者交叉解码一致 | 快 3.52×，页体大 31.75%。将写入速度与体积分开评估。 |

Blit 微基准用两轮预热、五轮交错采样取中位数。AOT 读表用两轮预热、七轮交错样本；计入本次调用的 worker 生命周期。I/O 数字由包裹数据源的计数器取得，表示向 source 请求的字节。Brotli 解码做两轮热身，七组各三遍；编码五组各一遍。Parquet 原有分项基准可用 `dart test benchmark/overhead_test.dart` 运行。这些数覆盖不同层次，不能相乘得到整库收益。[Blit 字节实现](https://github.com/unk-404/dart_blit/blob/9324297/lib/src/core/bytes.dart) · [Parquet 基准](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/benchmark/overhead_test.dart)

### 1.2 性能改动之前的正确性基线

| 分项 | 已发现的行为 | 应固定的回归断言 |
|---|---|---|
| Blit IndexedDB 大范围读 | Chrome/dart2js、合法 8 B 块、非零数据，关闭重开后一次读 128 块全对，129 块时首块为零，130 块时最早两块为零，完成长度仍正确。代码先将整次请求装入 128 项 LRU，再从缓存组装结果。默认 64 KiB 块对应约 8 MiB 边界。 | 当前事务获得的数据直接交付目的区，再独立更新 LRU。只对确认不存在的记录补零，覆盖非对齐、跨界、重复读取。 |
| 谓词依赖被投影掉 | 同一 fixture 的 `i64 < -2990`，输出含 i64 得 2 行，只输出 str 得 1,000 行。 | 候选读取列取输出列与过滤依赖的并集。最后只返回输出列，对任意投影验证相同行标识。 |
| 字典回退 | PyArrow 26.0.0 写入 8,192 行字符串，同一块合法切换字典与 PLAIN。PyArrow 能读回全部值；Dart 报只有 640 个字典索引、预期 8,192。 | 按实际页序向列目标追加。字典只供字典编码页解引用，覆盖混合页、null、跨页边界。 |
| DECIMAL 与布尔统计 | Dart 重写 `[-3.00, 2.00, -1.00, 5.00]` 后数据正确，统计却为 min=2.00、max=−1.00。PyArrow 查询 `dec == -3.00` 因此返回 0 行。全 false 列的 max 被写成精确的 true。 | 读端、写端和页索引共用物理类型、逻辑类型和 ColumnOrder 的比较规则。覆盖负数、unsigned、NaN、±0、全 null 和旧统计。不确定时放弃剪枝。 |
| 串并行校验和旧式 levels | 源码中 worker 重建 reader 时遗漏 `verifyCrc`。V1 旧 BIT_PACKED 的上层读取无条件消费四字节长度。 | 同一文件显式开校验时串并行结果一致。独立实现提供旧 BIT_PACKED 样本，按位宽与条目数推导长度，同 RLE 的长度规则分别验证。 |

[IndexedDB 缓存](https://github.com/unk-404/dart_blit/blob/9324297/lib/src/io/web/idb_bytes_file.dart#L176) · [谓词](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/predicate/predicate.dart#L95) · [混合页解码](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/column/page_reader.dart#L328) · [Apache 类型排序](https://parquet.apache.org/docs/file-format/types/logicaltypes/) · [Apache 编码规则](https://parquet.apache.org/docs/file-format/data-pages/encodings/)

## 2. Blit 性能工程

| 顺序 | 改动 | 验证对象 |
|---|---|---|
| B1 核心 bytes | 修单次复制和有界搜索。COW 单独选择脱离共享所需的容量，真正不足才几何增长。保留常规 O(1) slice、无别名冲突时的 freeze。 | 独立复制、窗口偏移、保留多个快照、split 后继续写、外部已借出的可写视图。记录复制字节、峰值与稳定容量。 |
| B2 批 I/O | 底层直接接收变长 offset、length 或目的区，返回每项实际完成数。优先向 IOCP、io_uring、worker pool 提交真正批次。连续读取按复用概率选择一次合并或直接写目的区，限制请求数与在途字节。 | 单段/批段、EOF、短读、原提交顺序。区分老定长补零与实际短读。统计系统提交数、额外搬运量、p95/p99。 |
| B3 Native 与 worker | 小负载按需开 worker；队列使用 FIFO，减少头删和跨 isolate 发送前的拼接。IOCP 复用每 worker 的完成槽和有上限的批缓冲，等在途请求排空才归池。将整文件 `blit.copy` 改为有界读写。 | 分开打开、首读、稳态和 flush。测队列深度 1/4/16/32/64、冷热缓存、对齐 direct 路径、源目标同文件及别名。TTD 构建也计入成本。 |
| B4 内存与 unsafe | Native 现有分箱继续用，改善跨页随机释放后的非满页复用和旧缓存归还；记录逻辑缓存与实际分配，用全局字节预算控制驻留。池命中满足 `zero:true`。Web arena 修首块与空链的哨兵冲突，再测试分箱与碎片回收。短块和长块分别比较 typed-data 批量 move、fill、compare。 | 随机大小、长短命交错、对齐/非对齐、长共同前缀、双向重叠、grow 后 view。压缩回引用按重复展开语义单独验证。 |
| B5 Web 与写入时序 | IDB 每批先交付再缓存。OPFS 单列现有 SAB、可转移缓冲和事务提交的成本。对不连续写区间，优先精确写；只有满足独占且间隙完整读回才可合并读改写。地址快路径沿用相同权限、取消、关闭与缓冲归还契约。 | 真浏览器 JS/Wasm、Blob/IDB/OPFS 分列。取消和 close 后，任何仍由后端访问的内存都有有效 owner。 |

[公共批 I/O](https://github.com/unk-404/dart_blit/blob/9324297/lib/src/io/async_file.dart#L172) · [ReadFast](https://github.com/unk-404/dart_blit/blob/9324297/lib/src/io/read_fast.dart#L94) · [Allocator](https://github.com/unk-404/dart_blit/blob/9324297/lib/src/unsafe/blit_allocator_native.dart#L130) · [TTD 的构建与发送成本](https://api.dart.dev/dart-isolate/TransferableTypedData-class.html)

## 3. Parquet 性能工程

### 3.1 物理读取计划

1. 每次查询只绑定一次 schema、列投影、谓词依赖和行组筛选。先用可信的行组统计剪枝，等值或集合谓词按收益决定是否读取 Bloom。缺失或不能正确解释的统计保留候选。
2. 选择性读取按需加载 ColumnIndex 和 OffsetIndex。由谓词页推导候选**行范围**，再映射到每个输出列的页。各列页号可以不同。字典编码页把对应字典页加入计划。全扫描避免为无用索引付 I/O。
3. 对内存与 mmap 使用有生命周期保证的视图。本地文件向 Blit 提交变长范围。远端和浏览器按往返成本合并近邻范围，限制多读字节、并发和在途内存。长度可对稳定文件快照缓存，HTTP 用同一资源版本。footer 可用有上限的尾部窗口，保留首尾 magic、footer 长度及加密文件判定。
4. flat 列支持提前达到行数预算。nested V2 和已知行边界的索引页按整行处理；可跨页的 V1 延续 repetition 状态。先验证谓词与行数预算的语义，再测读取字节、范围数、解压页数和首批时间。

当前读端对叶列顺序 await，且一次读取整列块；已有索引读取函数可以复用。当前原生 auto 的 64 MiB 分界只作为对照，合适策略还取决于投影、设备和预算。[读表路径](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/reader.dart#L187) · [现有索引能力](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/metadata/metadata.dart#L321) · [Apache Page Index](https://parquet.apache.org/docs/file-format/pageindex/)

### 3.2 解码和组装

- RLE run 直接写最终 levels 或 flat validity，并累计 present/null count。移除 Uint32 → Uint8 → 再复制、再计数的中间步骤。全有效、全空、长重复段各有快路径，保留 level 值与输入范围验证。
- 保留已有对齐 PLAIN 数值视图和同编码多页预分配。BSS 直接转置进最终 typed buffer。bit-packing 对 0/1/2/4/8/16/32 等常见位宽按组解包，保留非对齐尾段与 JS 高低 limb 的精确性；DELTA 的前缀状态按页规则重置。字典谓词可先筛字典项再看索引。
- Binary payload 紧凑且有效时复用，仅生成包含 null 槽的 offsets。nested 用连续范围和游标构造 offsets/validity，覆盖 null、空、重复及兄弟叶一致性。流 API 逐批交付；要求连续表时才合并。mmap、解压 scratch、批输出的生命期必须独立可解释。
- 小页及宽 schema 单独测试直接读取热 Thrift 字段并跳过未知字段的路径；恢复写入需要的原 footer 字段继续保留。CRC 和 Bloom 有明显占比时再测试分块 CRC 和更低分配的精确 xxHash64，校验字节序及既有 oracle。

[levels](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/encodings/levels.dart) · [页解码](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/column/page_reader.dart) · [nested 组装](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/table/nested_assembler.dart) · [Dart 数值表示](https://dart.dev/resources/language/number-representation)

### 3.3 写入与并行

- required flat 目前逐行装箱，大列快路径主要限于 optional、全有效且至少 4,096 行。以 typed column、行区间和 validity 驱动页编码。required 仍要验证 null。Bloom 和 ALP 按受影响的列开启，避免整表退出快路径。
- 字典用 data/offsets 计算 hash，按内容确认碰撞，同时生成 index。以字典字节、索引位宽和预期收益决定是否继续。读端混合页修正后才启用更积极的字典回退。
- 统计逐页归并，关闭索引时省去页索引对象。内存输出最多做必要的最终合并，文件和顺序 sink 接收页头及页体片段。按实际完成的写入累计 offsets，保留 footer、flush、resume 与旧行组提交次序。
- V2 只压缩 values。压后更大时可显式写 `is_compressed=false`，严格核对原样 values 长度。V1 与字典页服从列块 codec。启用 CRC 时对最终落盘页体计算标准 CRC32，排除页头。
- worker 使用显式任务参数并传投影后的列块，限制 I/O 并发、CPU 并发与内存，按序交付。对快慢行组动态补充任务，区分复用会话与每次建池。权重来自选中列解压量、codec 和可运行任务数。

[写端列拆分](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/writer/shredder.dart#L317) · [流式写入](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/writer/stream_writer.dart) · [Apache 页定义](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift) · [页校验](https://parquet.apache.org/docs/file-format/data-pages/checksumming/)

## 4. 四个 codec 的具体优化

| 库 | 优先实施 | 保真与测量 |
|---|---|---|
| Brotli | Parquet 按已知页大小走 V2 checked decodeInto。writer 独立选择速度/体积策略。V2 encodeInto 暂仍先编码后复制，真正的直接输出需另做。 | 保持每页独立 RFC 7932 流和输出上限。扩大至 AOT/Web、其他列、不同页大小后决定默认策略。 |
| Snappy | 汇合长度 varint 读取和验证，再向最终缓冲解码。每 64 KiB 片段的 hash table 清零与缩表/代际标记做 A/B。 | Parquet 使用 raw block。精确目标与私有尾区分别计量，保留重叠回引用和损坏数据检查。 |
| Zstd | 按 worker 复用真正的 encoder/decoder 工作区，避免每页 codec getter 重建对象。仅复用工作内存，每个独立帧重置历史。 | VM 当前直写快路径需要 128 KiB 私有尾区。比较精确目标、复用尾区和末块暂存。覆盖未知帧长度、拼接帧、窗口上限、checksum、字典和 Web。 |
| LZO | 已有工作区复用和解码到最终缓冲。写端压入有界预留区并回填 BE 长度，或分段向 sink 写 header/body，省去每块临时结果再拼接。 | 保留 raw LZO1X 读取、现行 Hadoop 多块多段兼容和 writer framing；用 Hadoop/Java 实现互验。lzop、旧 LZ4、LZ4_RAW 及 GZIP 各用自己的协议。 |

[Parquet 压缩适配器](https://github.com/unk-404/dart_parquet/tree/cc9b2cd/lib/src/compression) · [Apache 压缩规范](https://parquet.apache.org/docs/file-format/data-pages/compression/)

## 5. 性能交付与验收

1. **修基准和正确性。** Blit 修正 mem.write4K 写区与校验区不一致。Parquet 的 flat Brotli、flat Zstd、nested Snappy 三个 fixture 均小于现有 1 MiB 并行门槛，显式四 worker 的 .mt 标签会实际串行。把实际 worker 数写入结果。同一 Uint8List 的暖 footer 会命中 Expando，和 Rust 的重解析需分开对照，两边执行相同结果校验。
2. **独立拿下确定收益。** Blit B1、Brotli 解码和 required flat writer 分别提交和测量。Parquet 建发布依赖与本地 Blit 联调两套基线，能区分调用者与下层收益。
3. **联调物理 I/O。** 先做变长批读、查询计划、flat 提前终止与页级 writer，再做 typed levels、nested 和有界 worker 池。每次比较全扫、窄投影、高/低选择率、首行与大规模写出。
4. **用真实负载选择特化。** 测速并列逻辑吞吐、压后字节、读取放大、p50/p95/p99、峰值 heap/external/RSS，以及 GC、打开与首批开销。使用相同数据、选项和 durable flush，区分冷/暖和同步/异步。Rust、PyArrow、Hadoop 仅用于独立对照。执行 Windows JIT/AOT、Linux 后端及真实浏览器 JS/Wasm 回归，报告方差与退化场景。暂不承诺整库加速倍数。

[Blit 基准](https://github.com/unk-404/dart_blit/tree/9324297/benchmark) · [Parquet 基准](https://github.com/unk-404/dart_parquet/tree/cc9b2cd/benchmark) · [Apache 测试语料](https://github.com/apache/parquet-testing)

## 6. v3 的公共 API 边界

这里的 **v3** 指下一代 Dart 公共 API。建议正式发布使用各包 **3.0.0**，先发布预览版验证迁移成本。Parquet 的 `FileMetaData.version`、Data Page V1/V2、codec ID、压缩格式和持久化布局各有独立的规范与兼容周期。库的发行版本不写成新的文件格式版本。

| 使用者要完成的事 | 唯一推荐入口 | 扩展位置 |
|---|---|---|
| 持有字节、随机访问、顺序读写、批量 I/O | `package:blit/blit.dart` 的 `Bytes`、`BytesMut`、`BlitFile`、`BlitCursor` | `native.dart`、`web.dart` 提供类型化工厂；`unsafe.dart` 提供原始内存。 |
| 压缩一页或解压到已有内存 | 对应算法包的主库，按 wire format 选一种 codec | 四库导出同一份 `ByteCodec`/`ByteCodecSession` 契约；字典、级别和帧策略属于算法包。 |
| 接 Dart 字节流 | 对应格式的 SDK `Converter<List<int>, List<int>>` | 真正增量的方向提供专门的 stream converter。一个裸块需要由外层提供边界。 |
| 打开 Parquet、查询、写出、映射业务对象 | `package:parquet/parquet.dart` 的 `Parquet`、reader、scan、writer、batch、row adapter | `io.dart`、`web.dart` 接平台对象；`format.dart`、`advanced.dart` 承载确有外部用户的低层能力。 |

四个 codec 都已经依赖 Blit。提议在 Blit 增加独立的纯 SDK library `package:blit/convert.dart`，只定义有限字节变换的共同类型和错误。它只导入 `dart:typed_data` 等可移植 SDK 库，**无算法枚举、无 Parquet codec ID、无全局注册表**。各算法主库 re-export 同一声明，Parquet 通过该声明调用实现。应用只做 I/O 时不必接触它。这个选择同时解决 Dart 名义类型需要同一声明的问题，并省掉第七个包的发布、版本求解和维护成本。依赖方向为 Parquet → 算法包 → Blit，以及 Parquet → Blit；Blit 不反向导入任何算法包。

## 7. Blit v3

### 7.1 合并门面，明确用法

现有八个公开 library。两个 buffer barrel 重复导出；`BlitFile` 和 `AsyncFile` 的 `readAt` 同名，一套返回新字节，另一套填目标区并返回计数。旧简单门面 `write(Object)` 会截断原文件，`readAll` 从当前位置读起。v3 把位置式操作放在一个句柄上，游标单独创建。主入口不再接受任意 `Object` 作为字节或路径。

```dart
import 'dart:typed_data';
import 'package:blit/blit.dart';

Future<void> readHeader(String path, Uint8List scratch) async {
  final file = await BlitFile.open(path); // 默认 readExisting
  try {
    final magic = await file.readExactlyAt(0, 4);
    final n = await file.readIntoAt(4, scratch);
    print((magic[0], n));
  } finally {
    await file.close();
  }
}
```

| 建议签名或类型 | 契约 |
|---|---|
| `BlitFile.open(String path, {BlitOpenMode mode = BlitOpenMode.readExisting, …})` | 另列 `readWriteExisting`、`openOrCreate`（读写，保留已有内容）、`createNew`（排他创建）、`replace`（可创建，截断后写）。IO profile、durability 和字节预算为独立设置。可读性、文件是否存在和截断行为可从 mode 判定。 |
| `Future<Bytes> readAt(int offset, int length)` / `readExactlyAt` | 普通读允许短读，返回自持有的结果；正长度请求在 EOF 返回空。exact 版本补读至完成，否则抛含请求区间与实际长度的 EOF 错误。位置式操作不改变游标。 |
| `Future<int> readIntoAt(int offset, Uint8List destination)` / `Future<int> writeAt(int offset, Uint8List source)` | 返回实际完成数。调用者以 `Uint8List.sublistView` 指定区间，完成前保留缓冲并遵守借用约束。 |
| `Future<void> writeAllAt(int offset, Uint8List source)` / `replaceContents(Uint8List source)` | 前者处理短写，零进展时失败；后者明确全文件替换。常规替换的中途失败可能留下部分内容，原子替换如有需要应由明确支持该语义的工厂提供。 |
| `readRanges(List<ReadRange>)` / `readIntoRanges(List<ReadIntoRange>)` | 每项可变长，分别返回按提交顺序排列的 `List<Bytes>` / `List<int>`，与逐项读取结果等价。后端可合并范围、直接填目标，预算约束在途字节。重叠目标区拒绝；相互覆盖的批写必须维持声明的顺序。 |
| `BlitCursor cursor({int position = 0})` | 每个游标独立，提供 `readInto`、`writeAll`、`readToEnd`、定位与顺序流适配。游标关闭不转移文件所有权。保留 append、truncate、flush 和幂等的异步 close，区分普通 close 与所选持久化保证。 |

对下游公开窄接口 `BlitReadSource`，基本操作是异步 length、`readIntoAt`、`close`；可选能力 `BlitBatchSource` 接变长批读。自定义 source 只实现基本接口就可工作。普通开发者始终操作同一个 `BlitFile`；后端选择及是否批量提交可通过诊断观察。native 另提供持有生命周期的 `MappedRegion` 借用与显式 close；Web 的 Blob 返回只读 source，OPFS/IDB 工厂返回对应权限的文件句柄。跨包依赖必须使用这些公开接口。

### 7.2 字节、别名和 unsafe

- `Bytes.view(TypedData source, {int start = 0, int? end})` 借用相对于**当前视图**的字节区间，保留原 `offsetInBytes`；`Bytes.copyOf(List<int> source, …)` 建独立快照；`slice(start, end)` 继续 O(1)。区间统一半开。普通 `asUint8List()` 是只读共享视图，`toUint8List()` 返回独立可写副本。原始可写 source 的修改仍对借用的 `Bytes.view` 可见，因此不能无条件缓存内容哈希。
- `BytesMut` 表达可增长 builder；固定目的区 writer 和 reader 游标保留各自功能，位宽、端序和区间命名一致。`freeze()` 要能承诺稳定快照。未借出可写别名时继续 COW；对已发出的可写视图，须复制隔离，或在高级 API 通过有作用域的 borrow 管理。只读包装本身不能撤销外部持有的可写别名。
- `unsafe.dart` 集合原始句柄及受控的 unchecked 操作，Native 和 Web 工厂暴露真实的平台能力。明确 owner、偏移范围、allocator 配对、何时释放，及 Web memory grow 以后如何重取 view。已提交 I/O 的缓冲在取消、关闭、出错时都要等后端归还后才能释放。公共 bytes、codec、Parquet 路径只需安全接口。沿用现有 OS 后端，不新增 native binding 或外部实现。

### 7.3 迁移

| 旧入口 | 新调用 | 迁移要点 |
|---|---|---|
| `blit.open(path)` / `AsyncFile.open(path)` | `BlitFile.open(path, mode: …)` | 旧前者默认读写且可创建，需显式 `openOrCreate`；旧后者的只读用法可用新默认。 |
| `BlitFile.write(data)` / `AsyncFile.writeFrom(slice)` | `replaceContents(bytes)` / `cursor.writeAll(bytes)` 或保留计数的游标写 | 核对是否允许短写、是否依赖游标及截断。普通 `List<int>` 先显式转换，`Uint8List` 和已有 bytes view 可直接走热路径。 |
| `BlitFile.readAll` / `AsyncFile.readAt(offset, ReadBuf)` | `cursor.readToEnd()` / `file.readIntoAt(offset, destination)` | 保留旧位置；迁移部分已填的 ReadBuf 时只传未填区，并推进实际完成数。 |
| `bytes.dart`、`blit_buffer.dart`、`blit_io.dart`；同名 `toBytes` | 主库；按意图用 `view`、`copyOf` 或 `freeze` | 旧 extension 与实例方法的复制语义受静态类型影响；可写 view 的调用需人工确认。 |
| `blit_native.dart`、`blit_web.dart`、`unsafe_raw.dart` 和下游 `blit/src/…` | 类型化平台工厂、公开的 batch/mapping 能力及 `unsafe.dart` | 大范围读取、close、资源释放从门面一路传到后端。文件系统、原始地址和存储布局的细节无需在普通主库出现。 |

[既有简单门面](https://github.com/unk-404/dart_blit/blob/9324297/lib/src/io/simple.dart) · [Dart API 命名惯例](https://dart.dev/effective-dart/design) · [SDK 短读语义](https://api.dart.dev/dart-io/RandomAccessFile/readInto.html)

## 8. 压缩库 v3

### 8.1 一种字节调用方式，一种类型对应一种格式

所有稳定实现共享下面的类型契约。每个算法包主库导出自己的具体类型和同一份公共类型。核心方法同步，CPU 并发由调用方选择的 worker 管理。代码仅给出公共签名。

```dart
abstract interface class ByteCodecOperations {
  Uint8List encode(Uint8List input);
  Uint8List decode(Uint8List input, {int? expectedLength, int? maxOutputLength});
  int encodeInto(Uint8List input, Uint8List output);
  int decodeInto(Uint8List input, Uint8List output, {int? expectedLength});
}

abstract interface class ByteCodec implements ByteCodecOperations {
  ByteCodecSession openSession();
}

abstract interface class ByteCodecSession implements ByteCodecOperations {
  void close();
}
```

- `encode`/`decode` 返回调用者可以长期持有的独立结果。两个 `Into` 均输入在前、目标在后，返回字节数。传入 sublist view 就能选目标区间。成功时只承诺输出的前 `n` 字节；实现只可写进调用者传入的目标视图。外部不可见的余量由实现负责。失败时目标视图内部可能已部分更新，不交付有效结果。
- `expectedLength` 表示必须完全相等，零是有效值；`maxOutputLength` 是整个操作的硬上限，同时指定时要检查两者一致性。Into 的目标容量天然是上限。raw LZO 分配式解压必须给精确长度或硬上限；调用者自备目标时无需额外猜长度。窗口、字典和 scratch 另有资源限制。确定的编码容量上界作为可选能力发布。
- codec 对象持有不可变配置；session 归一个 owner/worker，顺序复用 scratch。每次操作从独立的块/帧状态开始，失败后重置或明确使 session 失效，输出不借用会被下次调用覆盖的 workspace。格式错误、输出太小、超过上限、长度不符各有可辨识的错误种类，算法细节可作为 cause 保留。非法参数走 Dart 的 ArgumentError/RangeError。
- 普通调用推荐不重叠的视图。对旧 LZO 已承诺可重叠的操作，兼容层保持行为，v3 的 LZO 专用入口明确其允许的重叠条件；其余 codec 遇不支持的重叠在写入前拒绝。不要让一种算法的实现细节成为所有算法的契约。

```dart
// Parquet 的每页解压示意。page 已按 V1/V2 规则取得 values 或整个页体。
Uint8List decodePage(ByteCodecSession session, Uint8List page, int rawSize) {
  final result = Uint8List(rawSize); // rawSize 已通过 reader 的页预算检查
  session.decodeInto(page, result, expectedLength: rawSize);
  return result;
}
```

| v3 类型 | 磁盘格式和保留能力 | 从当前 API 迁移 |
|---|---|---|
| `BrotliCodec` | 标准 Brotli 流；提供 quality、window、受支持的 dictionary 与速度/体积策略。 | 合并根库、compat 的普通函数与 V2 分支。旧 V2 目的在前，迁移时换顺序；旧 size hint 继续作提示，只有明确要求时才能升为 expectedLength。 |
| `SnappyBlockCodec`、`SnappyFramedCodec` | block 用于 Parquet；framed 提供块边界、校验和及增量双向转换。 | 静态 Snappy 和旧 raw SnappyCodec 迁至 Block；SnappyFramingCodec 迁至 Framed，保留 CRC32C 策略及压缩级别。 |
| `LzoBlockCodec`、`LzopCodec` | Block 保留九个算法族及其合法级别，通过命名工厂表达，例如 `LzoBlockCodec.lzo1x(…)`。Lzop 单独表达容器头、块和校验。Hadoop framing 归 Parquet 兼容适配器。 | 保留 LZO1X 等旧选项和工作区语义；raw 目标容量映射为 max 或目标视图，不能误作实际输出长度。 |
| `ZstdCodec` | Zstandard 帧；保留格式化/原始字典、window、checksum、拼帧与跳过帧的既有行为。 | 主要调用保留 codec 概念，热循环改 `openSession`。手动管理的 `ZstdBuffer` 移到显式高级入口。 |

### 8.2 与 dart:convert、Stream 对接

SDK 的 `Codec<List<int>, List<int>>`、`Converter` 负责组合标准 Dart 转换；高吞吐的 Uint8List API 仍是实现内核。具有双向增量能力的格式可用 `asDartCodec()`，例如：

```dart
final codec = ZstdCodec().asDartCodec();
await inputFile.openRead().transform(codec.decoder).pipe(outputFile.openWrite());
```

| 格式 | v3 的 Stream 承诺 |
|---|---|
| Zstd、Snappy framed | 双向实现 `startChunkedConversion`。任意输入分片均可正确拼接，结束时处理尾段，暂停和取消传播到上游。 |
| Brotli | 解码方向提供 `streamDecoder`。现有 compat encoder 积累到 close，另一 encoder 可提前输出但保留完整历史。只有编码器通过有界内存与中途产出验收后才宣称双向有界流。预览期间明确暴露各方向实际能力。 |
| Snappy raw、LZO raw | 一个独立块由上层给定。多个 Dart Stream 事件不能自动成为多个压缩块。确需 SDK 单块适配时用显式有界适配器，累计到流结束只转换一次；raw LZO 同时绑定输出预算。真正由外层分好块的业务逐块调用 typed API。 |
| Lzop | 先保留整容器入口。按真实容器块和校验增量读写并通过测试后，再发布对应的 stream converter。 |

适配器在 Uint8List 上可直接走 typed 内核，对其他 List 只做必要转换。`ByteConversionSink.addSlice` 返回后调用方可以复用输入；跨事件保留的尾段需要自己持有。对比单块、逐字节分片、随机分片、空事件、截断、拼接帧以及取消。错误行为与任何大小的分片保持一致。[SDK Codec](https://api.dart.dev/dart-convert/Codec-class.html) · [分块转换默认行为](https://api.dart.dev/dart-convert/Converter/startChunkedConversion.html) · [addSlice 生命周期](https://api.dart.dev/dart-convert/ByteConversionSink/addSlice.html)

## 9. Parquet v3

### 9.1 一条查询链，三种交付形态

常规调用顺序是 **打开输入 → 描述要读什么 → 选择以批、表还是 Dart 对象取结果**。一次性内存使用保留简短的同步入口。打开配置只管资源、校验和预算；投影、过滤、行组范围和行数上限只属于查询。

| 入口 | 返回与语义 |
|---|---|
| `Parquet.decode(Uint8List bytes)`、`Parquet.encode(ParquetTable table, {…})` | 同步内存便利 API，分别返回表和可独立持有的 Uint8List。需要内存投影、反复查询时使用同一内核的同步会话 `Parquet.openSync(ParquetSyncInput.bytes(bytes))`。 |
| `await Parquet.open(ParquetInput input, {ReaderOptions options = …})` | 返回异步 `ParquetReader`；可以先读 metadata/schema。同步 reader 由同步源创建，公开 sync scan/collect。异步源的类型上不提供调用后再失败的同步读。 |
| `reader.scan({List<FieldPath>? columns, ParquetExpr? where, RowGroups? groups, int? limit, int? batchRows})` | 返回可复用的不可变查询。绑定 schema 和依赖，验证列路径。每次执行独立读；每个返回的批流仅订阅一次。缺省投影表示全部，显式空投影保留匹配行数并输出零列。 |
| `scan.batches()`、`await scan.collect()`、`scan.rows<T>(T Function(RowView) read)` | 分别返回 `Stream<RecordBatch>`、连续 `ParquetTable`、`Stream<T>`。三者共用过滤/投影/limit 的结果和顺序。rows 逐批映射；collect 在物化预算允许时合并。 |
| `await Parquet.writer(ParquetOutput output, {required ParquetSchema schema, WriterOptions options = …})` | 一个异步 writer，`writeBatch`、`writeRows<T>`、`finish()`、`abort()`。另有显式 `writeRowGroup` 供需要精确物理分组的调用者使用。内存一次性写用 encode。 |

以下示例使用 `parquet/io.dart`，它重新导出主库，并为 Dart `File` 增加类型化适配。字段路径按段定义，字段名本身可以含点；`field('a').child('b')` 与 `field('a.b')` 指向不同字段。

```dart
import 'dart:io';
import 'package:parquet/io.dart';

typedef Sale = ({BigInt id, String city});

Future<List<Sale>> firstSales(File file) async {
  final id = field('id');
  final city = field('city');
  final reader = await Parquet.open(file.asParquetInput());
  try {
    final scan = reader.scan(
      columns: [id, city],
      where: field('country').eq('CN'),
      limit: 100,
    );
    return await scan.rows<Sale>((row) => (
      id: row.int64(id),
      city: row.string(city),
    )).toList();
  } finally {
    await reader.close();
  }
}
```

这里假定 id、city 为 required。country 是隐藏的谓词依赖，仅参与求值。`limit: 100` 表示最多 100 条**匹配**记录，按文件行序交付；`limit: 0` 可仅用 schema 形成零行结果。内置表达式区分 null、等值、区间和集合，自定义回调可声明依赖；未声明时按保守路径执行。索引与 Bloom 只能排除确定不匹配的行范围，保留最终过滤。将 `verifyCrc` 开关传至所有 worker；查询默认验证实际读取的带 CRC 页，需要检查整文件时使用独立的全量校验操作。

### 9.2 Dart I/O 和流的实际对接

| Dart 对象或来源 | 拟议调用 | 成本与资源约定 |
|---|---|---|
| `Uint8List`、typed data 子视图 | `Parquet.decode(bytes)` 或 `ParquetInput.bytes(bytes)` | 零拷借用输入时须保持内容稳定，支持显式复制；正确处理 offset 与 length。返回的普通列批在 reader 关闭后仍可使用。 |
| `File` / `RandomAccessFile` | `file.asParquetInput()`、`file.asParquetOutput()`；`ParquetIo.inputFromHandle(raf)` | 通过 File 工厂打开的句柄归会话，外部 RAF 默认借用且不被关闭。Dart RAF 共享文件位置，适配器需独占借用期间的游标或接受专用句柄并串行定位读取。不能承诺与外部同时操作同一 RAF 的游标隔离。 |
| Blit、HTTP Range、Blob、OPFS/IDB | `ParquetInput.source(source)`；`ParquetInput.ranges(length: …, read: …)`；Web 工厂接 Blob 或 Blit source | 能力协商后选择变长批读或基本读循环；核对实际返回长度，远端固定同一对象版本。普通跨平台主库不需要 dart:io、JSObject 或 HTTP 客户端类型。 |
| 一次性 `Stream<List<int>>` 输入 | `await ParquetInput.spool(stream, policy: …)`，再 `Parquet.open(input)` | 常规 Parquet 文件的 footer 在末尾。显式选择内存上限或平台临时存储及总容量，收完后开放随机读。超限、失败、取消都清理缓冲/临时文件；成功后所有权转交 reader，若 open 失败工厂也须释放。 |
| `IOSink` / `StreamSink<List<int>>` 顺序输出 | `ParquetOutput.toSink(sink)` | 可顺序写出页、元数据和最后的 footer。利用可等待的 `addStream` 或等价背压机制，完成前不重用输出块。默认借用外部 sink，finish 后调用者决定何时 close；工厂拥有的文件会被刷写并关闭。持久化级别依输出能力明示。 |

```dart
Future<void> writeBatches(
  Stream<RecordBatch> batches,
  ParquetSchema schema,
  IOSink sink,
) async {
  final writer = await Parquet.writer(ParquetOutput.toSink(sink), schema: schema);
  try {
    await for (final batch in batches) {
      await writer.writeBatch(batch);
    }
    await writer.finish();
  } catch (_) {
    await writer.abort();
    rethrow;
  }
  // sink 归调用者，由调用者决定何时关闭。
}
```

异步会话的 `close()` 返回 Future 并可重复等待；取消订阅时停止调度、释放或排空在途缓冲。普通批拥有其结果，或持有足以维持有效性的内存；显式借用型高级 API 才要求调用者归还 lease。writer 失败后保存首个错误并停止接受后续写入。finish 成功表示 footer 已交付且配置的 flush 已完成；abort 不给部分文件写一个看似成功的 footer，顺序 sink 已发出的字节无法收回。

恢复写入单独放在 `advanced.dart`。新 `ParquetResume` 接受经过验证的 checkpoint、匹配的 schema/field IDs 和具备所需读取、定位、追加或截断能力的目标。现有内存 writer 可以从完整文件或前缀恢复，stream writer 要求无 footer 前缀，这两种来源必须显式区分。保留以前提交的行组、索引、Bloom、列顺序和元数据，新增数据在检查通过后追加。[Parquet 文件布局](https://parquet.apache.org/docs/file-format/) · [Dart IOSink.addStream](https://api.dart.dev/dart-io/IOSink/addStream.html)

### 9.3 Schema、列向量与 Dart 模型

- **物理批与业务行共用列存储。** `RecordBatch` 是一批列向量；`ParquetTable` 是物化结果；一组共用的列索引与切片实现服务两者。旧 `ColumnVector` 只是 typedef，v3 为每种列保留一种规范名称。批可以小于一个行组。物理行组查询另用 `RowGroups` 选择器和 metadata，不能把 batch 号当作 row-group 号。
- **Schema 是显式边界。** 提供字段建造器描述 required/nullable、物理与逻辑类型、field ID、list/map/struct。读现有 schema 后按原描述写回。按名或按段路径绑定一次，对支持 field ID 的 schema 也可按 ID 绑定。未经声明的扩展类型提供原始表示或明确的 unsupported 结果。
- **业务映射无需反射。** `RowAdapter<T>` 携带 `schema`、`T read(RowView row)`、`void write(T value, RowBuilder row)`。应用可显式描述一个 Dart class 或 record；`scan.rows(adapter.read)` 读取，`await writer.writeRows(stream, adapter)` 分批填列。可选的 `RowAdapter.map(schema)` 支持脚本，默认热路径避免生成 `Map`。RowView/RowBuilder 仅在当前回调有效，显式取出的稳定对象及用户已构建的 T 可以保留。同一 adapter 批量运行前校验 schema 和绑定字段索引。
- **类型转换分级。** INT32 等可确切表示的值用 int；INT64/UINT64 的精确跨平台业务读取返回 BigInt，另给范围检查的 int 访问器和列批快路径。DECIMAL 保留 BigInt unscaled + scale；时间戳保留整数、单位和 isAdjustedToUTC，转 DateTime 时明确精度损失和时区策略；binary 为 Uint8List，UTF-8 逻辑列为 String。提供清楚的 nullable getter，区分缺字段、null、空字符串、空二进制、空列表与含 null 的列表。对 MAP 表现为 Dart Map 可能损失的信息，保留有序 entries 访问。Variant 的原始表示与解析层分开。
- **配置只出现一次。** ReaderOptions 管校验策略、I/O、并发与预算。scan 描述查询语义。WriterOptions 管物理行组/页目标、统计、页索引、Bloom、CRC 和每列编码/压缩策略。由 `ParquetCompression` 把格式允许的 wire ID 映射到正确 codec 和 framing，具体压缩配置独立于列类型。外部实现只可替换其确实支持的标准编码；默认 API 不给任意私有编号写进文件。构造器预检不合法的类型/编码组合，预览编码需显式 opt-in。

业务写入也可以只接触 Dart record。以下定义沿用读取示例中的 `Sale`，假定这一次输出文件只包含 id 和 city。适配器声明一次 schema，编码每一批时直接填列。若应用要保存源文件的其余字段和元数据，应在列批层保留完整 schema。

```dart
final saleId = field('id');
final saleCity = field('city');
final saleAdapter = RowAdapter<Sale>.define(
  schema: ParquetSchema([
    ParquetField.int64('id', nullable: false),
    ParquetField.string('city', nullable: false),
  ]),
  read: (row) => (id: row.int64(saleId), city: row.string(saleCity)),
  write: (sale, row) {
    row.setInt64(saleId, sale.id);
    row.setString(saleCity, sale.city);
  },
);

Future<void> saveSales(File file, Stream<Sale> sales) async {
  final writer = await Parquet.writer(
    file.asParquetOutput(), schema: saleAdapter.schema,
  );
  try {
    await writer.writeRows(sales, saleAdapter);
    await writer.finish();
  } catch (_) {
    await writer.abort();
    rethrow;
  }
}
```

已有 `Iterable<Sale>` 可通过 `Stream.fromIterable(sales)` 走相同入口。writer 应按行数及可变长 payload 的字节预算分批，对上游施加背压。required 未赋值、INT64 越界、字段类型不匹配均报告字段路径和行位置。只做字段提取时，直接采用第 9.1 节的 mapper 即可，无需实现反向写入。

### 9.4 迁移与兼容

| 旧 API 或行为 | v3 写法 | 需确认之处 |
|---|---|---|
| `ParquetReader.fromBytes(x).readTableSync()`、`writeParquetTable(t)` | `Parquet.decode(x)`、`Parquet.encode(t)` | 对连续查询使用同步会话；metadata 冷解析和同一输入复用分开计时。 |
| `reader.readTable / readBatches / readRowGroups` 上的多套参数 | `reader.scan(…).collect() / .batches()` | 旧 `readRowGroups` 一次一组；依赖这一点的调用使用显式行组选择，不以新 batch 边界推断文件元数据。 |
| `columns: []`、`maxRows`、自定义 predicate | 全选用缺省投影；`limit` 是过滤后的输出上限 | 旧空列表表示全选，新空列表表示零输出列。旧 maxRows 在过滤前消耗候选预算，需完全保留时用兼容适配器执行原顺序，不能机械改名。旧 dotted path 转成明确路径段。 |
| `openSource*`、`openBlitSource`、`MmapSource`、`ParallelBytesFileSource` | 平台 input 工厂、`ParquetInput.source`、公开的 Blit 能力 | 删除跨包私有 import；资源持有者显式，旧异步 source 的关闭需要改为 await。 |
| `ParquetWriter.add`、`ParquetStreamWriter.add`、`writeParquetTableToFile` | `Parquet.writer` 加 `writeBatch` 或 `writeRowGroup`，再 await finish | 旧一次 add 对应物理行组。要保持分组与可复现输出，明确选 writeRowGroup 和旧 writer profile。 |
| 根库 re-export 的底层元数据、后端、CDC、Variant 和恢复接口 | 常用 schema/列/逻辑值留根库；wire 类型去 `format.dart`，物理诊断与 resume 去 `advanced.dart`，业务功能可独立导入 | 兼容 barrel 提供来源映射。保留能 round-trip 未修改元数据的通道及既有功能覆盖。 |

[当前公开导出](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/parquet.dart) · [旧空投影与路径规则](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/schema/projection.dart) · [旧 batch 与 table](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/table/record_batch.dart) · [现有 reader 生命周期](https://github.com/unk-404/dart_parquet/blob/cc9b2cd/lib/src/reader.dart)

## 10. 跨包迁移与发布验证

| 阶段 | 产物 | 通过条件 |
|---|---|---|
| ① 固定对照 | 0.2.x 公共符号清单、旧默认参数与行为、协议互操作 fixture 和第 1 节的回归测试 | 发布依赖和 workspace 联调分别可复现；需要结果等价、字节兼容或只要求格式互通的用例各有明确断言。 |
| ② 先定契约 | Blit v3 预览主库、独立变换契约、平台适配和兼容层 | 内存、短读写、批结果次序、关闭和取消的一套契约测试能在多个后端共用；根库在 VM、JS、Wasm 编译与运行。第三方可仅实现一个基本 source 接入。 |
| ③ 四库独立迁移 | 各自发布 v3 预览，共用 one-shot、Into、session、错误与 SDK 分片测试；各自保留特有协议向量 | 交叉解码、确切长度、子视图、尾部、共享 workspace 以及独立帧重置全部通过。逐格式公布真正支持的增量方向与内存上限。 |
| ④ 接入 Parquet | 新 reader/scan/writer、File/StreamSink/Blob/Range 工厂、Dart record/class 映射、稳定 Blit range 能力 | 同一选择条件和投影通过 sync/async、batches/collect/rows、串并行返回相同行；PyArrow/Apache 读取新输出，新库读旧文件。无下游 `package:blit/src/` import。 |
| ⑤ 迁移消费方并发布 | 一页入口速查、按旧符号查找的迁移表、示例项目和预览→正式的依赖矩阵 | 对只改 import/同义名的调用给安全替换；打开权限、短写、所有权、长度提示、压缩格式、LIMIT 与 group/batch 等语义改变逐条审查。发布顺序为 Blit → 各 codec → Parquet，并对发布到 pub 的真实组合运行消费者测试。 |

兼容转发只用于语义等价的旧名称。需保留旧行为时可先在旧发布线加弃用提示，或在 v3 的 opt-in `compat.dart` 中提供真实适配器；主文档只展示一种推荐写法。性能验收同时跑现有应用路径、v3 便利 API 和直接批/Into 路径，报告额外的分配、复制和请求数。此方案不要求读写同一逻辑文件时各算法输出字节天然一致；凡旧 profile 或测试明确承诺字节兼容，都保留单独的 golden 验收。

## 11. v3 预览实施与验证（2026-12-03）

正式版为 `3.0.0`，使用 pub.dev 上的 `^3.0.0` 依赖。下文的实测针对 `v3-api-performance` 分支的 `3.0.0-dev.1` 预览源码。本文第 1～10 节保留分析时的基线、候选和设计草案。下面记录实际接口和实测范围。工作区根和 Parquet 仓库各保留一份此文档，方便从分支审阅。

### 11.1 已交付的调用面

| 库 | v3 主入口 | 兼容与能力 |
|---|---|---|
| Blit | `BlitFile.open`、显式模式、位置读写、变长 `readRanges` / `readIntoRanges`、独立 `BlitCursor` | `advanced.dart` 提供底层异步 I/O，`native.dart` 与 `web.dart` 提供平台能力，`compat.dart` 保留旧全局门面及其默认打开行为。 |
| Brotli | `BrotliCodec` | 已知容量直接解码，流解码与 `dart:convert` 对接。`fastEncoding` 单独选择速度取向的编码器。 |
| Snappy | `SnappyBlockCodec`、`SnappyFramedCodec` | Parquet 使用 raw block。framed 保留 CRC32C 和 Dart 分块流转换。 |
| Zstd | `ZstdCodec` | session 复用工作内存，独立帧重置，解码总长度限制覆盖拼接帧和未知帧大小。手动释放的缓冲区位于 `unsafe.dart`。 |
| LZO | `LzoBlockCodec`、`LzopCodec` | raw 选择算法族并提供解压容量；lzop 使用容器校验。Parquet 的 Hadoop 大端分块留在 Parquet 格式适配层。 |
| Parquet | `Parquet.open/openSync/decode/encode/writer`、`scan`、`batches/rows/collect`、`RowAdapter<T>` | `io.dart` 对接 File、RandomAccessFile，`web.dart` 对接 Blob、OPFS、IndexedDB。顺序写入支持 StreamSink、背压、finish 和 abort。原始元数据与页头在 `format.dart`，物理行组、checkpoint 等在 `advanced.dart`。 |

四个压缩库的主库导出同一份 `ByteCodec`、`ByteCodecOperations` 和 `ByteCodecSession`。四种调用是 `encode`、`decode`、`encodeInto`、`decodeInto`，目标缓冲区均为第二个参数。分配式解压支持精确长度和最大长度。旧公开符号可从各库的 `compat.dart` 导入。预览分支用 `pubspec_overrides.yaml` 固定当时测量的提交。正式版应用直接声明 pub.dev 依赖，例如 `parquet: ^3.0.0`。

### 11.2 实际改动与正确性

- Blit 的有界搜索在区间末端停止，独立复制只复制一次。不可变视图、freeze 后 clear、缓冲池预算与回收均有回归覆盖。原生批读把不等长请求送入 IOCP / io_uring，保留每一项的短读计数与次序。浏览器 IndexedDB 跨越 128 个缓存块的读取直接将事务数据交付目标。使用现有平台后端，未新增 native binding。
- Parquet 的 flat 查询按隐藏谓词和输出列联合规划。先看行组，适用时再读 Bloom、ColumnIndex 和各列自己的 OffsetIndex；按相交行区间选页，并保留字典页。最后逐行核验与应用 LIMIT。HTTP Range 有界合并请求。嵌套投影或复合谓词可走整块解码。非索引输入也可从相同 API 得到相同结果。
- 混合字典 / PLAIN 页按文件页序解码。V1 旧 BIT_PACKED levels 按条数与位宽读取，V2 原样 values 检查声明长度。CRC 覆盖串并行读取。修复负 DECIMAL、全 false 布尔列和对应页统计。required flat 数值走 typed buffer，无效值仍检查。字节列展开 null 时只建 offsets，INT64 拼接直接复制 typed data 或两组 32-bit limb，LZ4 解压直接填最终缓冲区。
- Dart records / classes 可读写 flat schema；嵌套写入用列批。整数与 decimal 保留 BigInt 精度，字段按路径段绑定，支持名称中含点。旧文件 footer 中声明 0 行、实际行组共 6 行的历史样本，同时验证原始声明和实际值；仅含键的 MAP 对照 Arrow 的键序列验证每个值与空值。
- 独立构造的 111 B V1 fixture 使用定义级别字节 `0xA8`，Dart 按规范读得 `[10, null, -5, null, 7]`。PyArrow 26.0.0 对该已废弃编码给出不同的空值位置，DuckDB 1.5.6 报缓冲区不足，Polars 2.0.0 要求长度前缀。Apache parquet-java 1.16.0 从同一文件解析 footer、页头、定义级别和物理值，独立读得相同五行。此项已加入互操作 CI。参考 reader 选择 BIG_ENDIAN，根据条目数和位宽计算字节数。新写入文件使用 RLE levels。[Apache Parquet 编码规范](https://parquet.apache.org/docs/file-format/data-pages/encodings/#bit-packed-deprecated-bit_packed--4) · [Java 编码分派](https://github.com/apache/parquet-java/blob/master/parquet-column/src/main/java/org/apache/parquet/column/Encoding.java#L168-L173) · [Java levels reader](https://github.com/apache/parquet-java/blob/master/parquet-column/src/main/java/org/apache/parquet/column/values/bitpacking/ByteBitPackingValuesReader.java#L69-L80)

### 11.3 可复核的测量

Blit 在 Windows x64、Dart 3.13.7 AOT 上用相同程序比较 `9324297` 与 v3 最终源码。每组重新启动进程，轮换先后顺序，预热两次，取九组中位数。

| Blit 实际工作负载 | 0.2.2 | v3 |
|---|---:|---:|
| 独立复制 1 MiB 子区间，每组 96 次，逐次检查写入原数组后副本仍独立 | 360.01 µs/次 | 178.74 µs/次 |
| 在 1 MiB 视图内搜索 64 B 窗口，唯一匹配字节位于整个视图末尾 | 576.37 µs/次 | 36.18 ns/次 |
| 从 1,024 B 开始，写入、冻结、清空 12 轮并保留全部快照，最终容量 | 2,097,152 B | 1,024 B |

有界搜索循环使用相同的 512 个起点。为使快路径计时充分，每组旧版运行 512 次、v3 运行 1,048,576 次。这项差距取决于窗口外剩余长度。快照实验逐个检查旧值，容量表示缓冲区报告的可用容量。

Parquet 在同一台 Windows x64 主机上使用同一份 benchmark fixture。基线为 `cc9b2cd` 与当时解析的已发布依赖；v3 使用本分支源码与固定 Git 依赖。比较原有同步读表和内存写表入口。每个独立进程对每项先预热两次，读全表测 6 遍、i64 投影 15 遍、写表 4 遍。交替交换两个可执行文件的运行顺序，取九组每次均值的中位数。表中单位为 ms/次，耗时越小越好。

| 负载 | 旧版 | v3 |
|---|---:|---:|
| Flat 读 · Brotli | 43.381 | 25.161 |
| Flat 读 · Snappy | 13.340 | 13.505 |
| Flat 读 · Zstd | 18.993 | 19.589 |
| Flat 读 · LZ4_RAW | 29.295 | 29.753 |
| Nested 读 · Snappy | 26.702 | 27.211 |
| 单列投影 · i64 | 3.048 | 2.991 |
| Flat 写 · Snappy | 22.449 | 22.784 |
| Flat 写 · 无压缩 | 15.388 | 15.199 |

Brotli 整表读取吞吐为基线的 1.72 倍。其他项目包含小幅上升和回落，其中 Zstd 在此组的耗时增加约 3.1%。这些数字用于同机比较，与 GitHub 托管运行器上的单次吞吐分别解读。

| 同一 576 行 PyArrow fixture，open 后计数 | 输出行 | source 请求字节 | 请求数 |
|---|---:|---:|---:|
| 完整投影 `id, label` | 576 | 6,232 | 2 |
| 仅输出 `label`，过滤 `id > 571` | 4 | 1,389 | 6 |
| 仅输出 `label`，过滤 `id IN (1, 2, 571, 575)` | 4 | 2,104 | 7 |
| 完整投影 `label` | 576 | 3,643 | 1 |
| 投影 `label` 且 `LIMIT 1` | 1 | 377 | 2 |

计入索引与字典读取，排除打开会话时的 footer。首行少读 89.7%，尾部 4 行少读 77.7%。表中请求数来自同步计数 source，远端耗时还取决于请求合并和往返延迟。Benchcat 新增 Blit 有界搜索、独立复制和 Parquet 索引扫描项。Parquet 多 worker 项显式启用 4 个 worker，footer 项每次实际解析；这些项目与旧图中的自动调度、缓存命中数值使用不同口径。[Benchcat](https://github.com/unk-404/benchcat)

### 11.4 互操作与后续实验

Parquet VM 完整套件本地 919 项通过，Chrome 270 项、Wasm 155 项通过。独立验证分两组。第一组以 PyArrow 生成的混合页文件为原表，Dart 写出 6 种压缩配置 × V1/V2 共 12 个文件。PyArrow 26.0.0 启用页 CRC 校验逐表比较，并检查 DECIMAL 统计和过滤命中数。第二组由仓库的 writer matrix 生成 58 个文件，比较物理 schema、行组、每列值校验和、空值和样例。PyArrow、DuckDB、Polars 对可解码的 50 个文件各自验证；其余 8 个使用这些引擎不提供的 LZO 解码器。58 个文件全部检查元数据。CI 的独立互操作作业上传 writer JSON 报告，并运行上述 Apache Java 旧编码样本。LZO 包另有 liblzo2 2.10 差分作业。

第 1～10 节中，跨页嵌套稀疏裁剪、反射以外的嵌套模型逐行写入、Brotli 编码直接写入目标、按设备自适应的 worker 调度与冷盘/RSS 的系统性测量，仍属候选实验。已公开的 Into 契约保证容量和返回计数，个别编码器可使用临时缓冲。更激进的编码器策略需要同时给出吞吐和压后体积。各包的 Git 预览与 pub.dev 正式发布分别管理。
