---
displayed_sidebar: "docs"
description: "ols 使用普通最小二乘法拟合线性回归模型，并返回拟合结果报告。"
products: [oss, enterprise, cloud, anywhere]
---

# ols

## Description

`ols`函数对输入数据执行普通最小二乘法（OLS）回归分析。它估计线性回归模型的系数，并返回相关的统计信息。

## Syntax

```Haskell
ols (y, X, use_bias[, variable_names])
```

## Parameters

- y: 数值类型的因变量。
- X: 独立变量的数值类型数组。
- use_bias: 一个表示是否使用偏差的布尔值常量。
- variable_names（可选）：一个表示是否在报告中替换变量名称的字符串值常量。默认值为空字符串，不替换。

## Return value

一份包含以下信息的报告：
- 每个独立变量的系数估计值。
- 系数估计值的标准误差。
- 系数估计值的t统计量。
- 与t统计量相关的p值。

## Usage notes

- 函数忽略 `y` 或 `X` 中任一元素为 NULL 的行。
- 每一行的 `X` 必须包含相同数量的元素，否则查询报错。
- 如果没有输入行，函数返回 NULL。

## Examples

建表：

```sql
create table testing_data (
    id int, 
    y double, 
    x1 double,
    x2 double,
    x3 double
)
properties(
    "replication_num" = "1"
);

insert into testing_data values 
    (1, 5, 1, 2, 3), 
    (2, 6, 2, 5, 7), 
    (3, 7, 3, 6, 9), 
    (4, 8, 1, 2, 3), 
    (5, 9, 3, 7, 12), 
    (6, 10, 4, 9, 15);
```

查询:

```SQL
SELECT ols(y, [x1, x2, x3], true) FROM testing_data;
```

结果:

```Plain
Call:
  lm( formula = y ~ x1 + x2 + x3 )

Coefficients:
.               Estimate    Std. Error  t value     Pr(>|t|)    
(Intercept)     6.052632    1.693232    3.574602    0.070128    
x1              0.473684    3.626427    0.130620    0.908029    
x2              -2.263158   2.558187    -0.884673   0.469661    
x3              1.473684    1.144056    1.288122    0.326620    

Residual standard error: 1.538968 on 2 degrees of freedom
Multiple R-squared: 0.729323, Adjusted R-squared: 0.323308
F-statistic: 1.796296 on 3 and 2 DF,  p-value: 0.377155
```

查询：

```SQL
SELECT ols(y, [x1, x2, x3], true, "d,a,b,c") FROM testing_data;
```

结果:

```Plain
Call:
  lm( formula = d ~ a + b + c )

Coefficients:
.               Estimate    Std. Error  t value     Pr(>|t|)    
(Intercept)     6.052632    1.693232    3.574602    0.070128    
a               0.473684    3.626427    0.130620    0.908029    
b               -2.263158   2.558187    -0.884673   0.469661    
c               1.473684    1.144056    1.288122    0.326620    

Residual standard error: 1.538968 on 2 degrees of freedom
Multiple R-squared: 0.729323, Adjusted R-squared: 0.323308
F-statistic: 1.796296 on 3 and 2 DF,  p-value: 0.377155
```

## ols_train

`ols_train` 拟合与 `ols` 相同的模型，但以 JSON 返回拟合出的系数，而不是报告。

### Syntax

```Haskell
ols_train (y, X, use_bias)
```

参数与 `ols` 相同。

### Return value

一个包含以下字段的 JSON 对象：

- `name`：模型名称，为 `"ols"`。
- `num_variables`：`X` 中的元素个数。
- `use_bias`：模型是否包含截距。
- `coef`：系数，按 `X` 中元素的顺序排列。如果 `use_bias` 为 `true`，截距为最后一个元素。

如果行数不足以拟合模型，返回的对象只包含一个 `Error` 字段，说明原因。

### Examples

```SQL
SELECT ols_train(y, [x1, x2, x3], true) FROM testing_data;
```

结果：

```Plain
{"coef": [0.47368421052612675, -2.2631578947368, 1.473684210526379, 6.0526315789474125], "name": "ols", "num_variables": 3, "use_bias": true}
```

## wls 和 wls_train

`wls` 和 `wls_train` 使用加权最小二乘法拟合线性模型，分别返回与 `ols` 和 `ols_train` 相同格式的报告和 JSON 对象。权重为 `w` 的行，相当于把该行重复 `w` 次。

### Syntax

```Haskell
wls (y, X, weight, use_bias[, variable_names])
wls_train (y, X, weight, use_bias)
```

### Parameters

- `weight`：该行的权重，DOUBLE 类型。不能为负数，否则查询报错。权重为 NULL 的行会被忽略。

其他参数与 `ols` 相同。

### Examples

为 `testing_data` 增加权重列 `w`，`id` 为 1 到 6 的行的值依次为 1、2、1、2、1、2。

```SQL
SELECT wls(y, [x1, x2, x3], w, true) FROM testing_data;
```

结果：

```Plain
Call:
  lm( formula = y ~ x1 + x2 + x3 )

Coefficients:
.               Estimate    Std. Error  t value     Pr(>|t|)    
(Intercept)     6.727273    1.681204    4.001462    0.057153    
x1              0.681818    3.793753    0.179721    0.873932    
x2              -2.772727   2.207238    -1.256198   0.335896    
x3              1.681818    1.140900    1.474115    0.278384    

Residual standard error: 1.809068 on 2 degrees of freedom
Multiple R-squared: 0.369682, Adjusted R-squared: -0.575794
F-statistic: 0.391001 on 3 and 2 DF,  p-value: 0.775227
```
