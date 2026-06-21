---
name: review-ai-refactoring-bugs
description: 系统性审查 AI 重构代码时引入的潜在 bug，包括共享可变状态、控制流语义变更和领域文档丢失
source: auto-skill
extracted_at: '2026-06-21T09:33:34.889Z'
---

# AI 重构代码 Bug 审查方法

## 背景

AI 在重构代码以优化性能（如复用对象、减少内存分配）时，容易引入三类隐蔽 bug。本技能提供系统性的审查方法，帮助在 code review 阶段发现这些问题。

## 审查流程

### 第一步：获取完整变更上下文

```bash
git diff HEAD          # 查看所有未提交变更
git log -n 5 --oneline # 查看最近提交历史
```

对每个修改的文件，同时获取原始版本和修改后版本进行对比：
```bash
git show HEAD:<file_path>  # 原始版本
cat <file_path>             # 修改后版本
```

### 第二步：检查共享可变状态

**高危模式**：AI 为了"优化"将对象拷贝改为共享引用。

审查要点：
- 搜索新增的 `setXxxReference`、`setXxxRef` 等方法
- 检查这些方法是否直接赋值引用（`this.field = param`）而非创建副本（`this.field = new HashMap<>(param)`）
- 追踪下游消费者是否修改该共享对象

**典型 Bug 模式**：
```java
// 原代码：每个对象有独立副本（安全）
point.setDimensions(new HashMap<>(sharedDims));

// AI 重构后：所有对象共享同一个 Map（危险）
point.setDimensionsReference(sharedDims);
```

**审查清单**：
- [ ] 新增的 setter 方法是否跳过了防御性拷贝？
- [ ] 下游代码（如 Sink、序列化器）是否只读访问该字段？
- [ ] 是否有并发场景（如 Flink 多线程）可能导致竞态条件？

### 第三步：检查控制流语义变更

**高危模式**：AI 将多个独立 `if` 改为 `if/else if` 链。

审查要点：
- 对比原始 `if/if/if/else` 与新 `if/else if/else if/else` 的行为差异
- 检查各条件是否存在重叠范围
- 验证重叠范围内的元素在新旧逻辑下的归类是否一致

**典型 Bug 模式**：
```java
// 原代码：元素可匹配多个条件（有意或无意）
if (group1.contains(key)) { map1.put(key, val); }
if (group2.contains(key)) { map2.put(key, val); }
if (group3.contains(key)) { map3.put(key, val); }
else { defaultMap.put(key, val); }  // 注意：else 只与 group3 配对

// AI 重构后：元素只能匹配一个条件
if (group1.contains(key)) { map1.put(key, val); }
else if (group2.contains(key)) { map2.put(key, val); }
else if (group3.contains(key)) { map3.put(key, val); }
else { defaultMap.put(key, val); }
```

**审查清单**：
- [ ] 各分组条件是否有交集？（如 xmeas_6-9 同时属于 continuous 和 continuous_reactor_feed_stream6）
- [ ] 重叠范围内的元素在新逻辑下是否被静默丢弃？
- [ ] 原代码的 else 配对关系是否正确？（常见 bug：else 只与最后一个 if 配对）

### 第四步：检查领域文档丢失

**高危模式**：AI 在"清理代码"时删除了领域特定注释。

审查要点：
- 检查被删除的注释是否包含业务领域知识
- 特别关注：采样频率、死区时间、物理单位、变量含义等
- 评估删除是否降低了代码的可维护性

**典型被误删的有价值注释**：
```java
// # Continuous process measurements XMEAS 1-22
//                                  sampling frequency: 3min
// # Sampled Process Measurements
//              *-->Reactor Feed Analysis (Stream 6) XMEAS 23-28
//                              Sampling Frequency = 0.1 hr (6min)
//                              Dead Time = 0.1 hr
//                              Units in Mol %
```

### 第五步：检查其他常见重构陷阱

- **未使用的常量/导入**：AI 可能声明了静态常量但未使用（如 `MAP_TYPE`），或保留了不再需要的 import
- **注释掉的调试代码**：AI 可能删除了 logger.info 等调试语句，虽然不影响功能，但降低了问题排查能力
- **类型擦除陷阱**：Java 泛型在运行时被擦除，`GSON.fromJson(json, typeToken.getType())` 即使 type token 与实际类型不完全匹配，运行时也不会报错

## 输出格式

每条评估按以下格式输出：

```
过程不满意，<触发节点+实际行为>；产物不满意，<具体代码问题+业务影响>
```

## 关键原则

1. **证据驱动**：引用具体的文件名、方法名、行号，不使用笼统形容词
2. **区分过程与产物**：分别说明"AI 做错了什么"和"代码哪里有问题"
3. **追踪下游影响**：不仅检查当前文件，还要检查消费该代码的其他模块
4. **关注隐蔽性**：优先报告编译通过但运行时可能出错的问题
