# Quadveil

Quadveil 是一个基于 4×4 数独的 Go 字节与流式编解码库。它用密钥建立字节映射，将每个字节编码为四条数独线索，并通过固定大小的位集交集完成 O(1) 解谜。

支持完整字节数据、文件和连续网络流，提供 ASCII、entropy 和自定义字节布局，仅依赖 Go 标准库。Go 版本以仓库根目录的 `go.mod` 为准。

## 接入

在 XDTS 项目中使用 `import "xdts.io/mysql/pkg/quadveil"`。

## 字节加解密

```go
package main

import (
    "fmt"

    "xdts.io/mysql/pkg/quadveil"
)

func main() {
    c, err := quadveil.New("双方相同的密钥",
        quadveil.WithMode("ascii"),
        quadveil.WithPadding(5, 15),
    )
    if err != nil {
        panic(err)
    }

    encoded, err := c.Encrypt([]byte("hello, 数独"))
    if err != nil {
        panic(err)
    }
    plaintext, err := c.Decrypt(encoded)
    if err != nil {
        panic(err)
    }
    fmt.Println(string(plaintext))
}
```

`Cipher` 初始化后可在多个 goroutine 中共享，每次加密使用独立随机状态。两个实例只要密钥和布局一致就能互相解码，padding 设置可以不同。输入切片不会被修改；完整数据解密失败时返回 `nil, err`。

## 可选参数

不传选项时，`quadveil.New(key)` 使用 entropy 布局，不添加 padding。

| 选项 | 行为 |
| --- | --- |
| `WithMode("ascii")` / `WithMode("prefer_ascii")` | ASCII 提示字节，`0x7f` 映射为换行符 |
| `WithMode("entropy")` / `WithMode("prefer_entropy")` | 二进制字节布局 |
| `WithCustomPattern("xpxvvpvv")` | 自定义布局：8 个符号，两个 x、两个 p、四个 v；ASCII 布局优先 |
| `WithPadding(min, max)` | 每个 padding 位置的概率百分比，要求 `0 <= min <= max <= 100` |

选项按传入顺序应用，同一种选项以后者为准。`New` 校验最终设置并返回错误；`nil` 选项会被忽略。选项可在多个实例间重复使用。

```go
c, err := quadveil.New("shared-key",
    quadveil.WithCustomPattern("xpxvvpvv"),
    quadveil.WithPadding(10, 20),
)
```

## 流式加解密

已有 `io.Reader` 和 `io.Writer` 时，用辅助方法复制整条流：

```go
// plainSource / encodedSource 是 io.Reader。
// encodedDestination / plainDestination 是 io.Writer。
n, err := c.EncryptStream(encodedDestination, plainSource)
if err != nil {
    return err
}
// n 是写出的原始字节数。

n, err = c.DecryptStream(plainDestination, encodedSource)
if err != nil {
    return err
}
```

需要持续读写时，每条流创建一个适配器并复用：

```go
writer := c.NewEncryptWriter(encodedDestination)
if _, err := writer.Write(firstChunk); err != nil {
    return err
}
if _, err := writer.Write(nextChunk); err != nil {
    return err
}

reader := c.NewDecryptReader(encodedSource)
buf := make([]byte, 4096)
for {
    n, err := reader.Read(buf)
    if n > 0 {
        // 先处理 buf[:n]，再判断 err。
    }
    if err == io.EOF {
        break
    }
    if err != nil {
        return err
    }
}
```

四条线索可以跨越任意输入分块，输出缓冲只有一个字节也可使用。writer 将一次 `Write` 串行化并立即输出，不需要 `Flush`；reader 由单个读取者使用。适配器与辅助函数不关闭底层文件或连接，由调用者结束数据流。

编码分批最多 32 KiB；writer 在两次写入间至多保留 2048 B 缓冲，reader 使用 512 B 内联缓冲及忙碌时借用的 32 KiB 缓冲。内存不随整条流长度增长。

## 编码与错误

四条线索解码为一个字节。无 padding 时编码长度为输入长度的 4 倍；padding 为 100% 时，一次非空 `Write` 的编码长度为 `9*n+1`。流中不附带密钥、布局或原始长度。

| 错误 | 含义 |
| --- | --- |
| `io.ErrUnexpectedEOF` | EOF 时剩余一至三条未完成的线索 |
| `ErrInvalidPuzzle` | 四条线索没有唯一的可用字节映射 |
| `io.ErrShortWrite` | 底层 writer 无进度或返回非法写入数量 |
| `io.ErrNoProgress` | 底层 reader 连续 100 次返回 `(0, nil)` |
| 底层 I/O 错误 | 原样向上传递，已经解码的数据可先于错误返回 |

writer 写入失败后，后续非空 `Write` 返回同一个错误。返回数量只包含完整写出的编码批次所承载的原始字节；已部分写出的批次不计入数量，应终止该流。reader 遇到错误后也会保留该错误。

解码器会忽略非线索字节，同一数据可以有多种编码。`Encrypt/Decrypt` 表示密钥驱动的可逆混淆，不提供密码学上的机密性保证、认证或完整性校验；错误密钥或损坏数据不保证被检测出来。

字节与终盘之间是固定替换关系。知道布局并取得覆盖全部 256 种字节的已知明文及其编码，即可建立终盘到字节的字典，恢复同一密钥和布局下的其他数据；随机线索、排列和 padding 不会消除这一关系。

当前洗牌使用 `math/rand` v1，其种子按 `2³¹-1` 归约，有效洗牌空间至多约 31 位。详见 [Go 随机源实现](https://go.dev/src/math/rand/rng.go)。

## O(1) 解谜算法

1. 固定顺序枚举全部 288 个有效 4×4 数独终盘。
2. 用密钥的 SHA-256 前 8 字节作为 `math/rand` v1 种子洗牌，前 256 个终盘分别对应一个字节。
3. 预计算每个终盘可唯一确定它的四线索组合，编码随机选组合及线索排列。
4. 每条线索指向由五个 `uint64` 构成的终盘位集，解码通过位集交集和唯一性判断得到终盘序号，即输入字节。

O(1) 指初始化后解一个四线索谜题的复杂度；完整 n 字节数据的加解码为 O(n)。初始化包含终盘和组合枚举，逐字节解码不需要回溯搜索。

映射表由 `Cipher` 在初始化时构建并在内部共享。文件和网络数据通过 `io.Reader`、`io.Writer` 接口接入。

## 开发

在仓库根目录运行以下命令，编译本包并执行静态检查。

```sh
go build ./pkg/quadveil
go vet ./pkg/quadveil
```
