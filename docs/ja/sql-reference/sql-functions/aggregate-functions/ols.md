---
displayed_sidebar: docs
description: "ols は普通最小二乗法で線形回帰モデルを当てはめ、その結果のレポートを返します。"
products: [oss, enterprise, cloud, anywhere]
---

# ols

## 説明

`ols` 関数は、入力データに対して普通最小二乗法（OLS）による回帰分析を実行します。線形回帰モデルの係数を推定し、関連する統計情報を返します。

## 構文

```Haskell
ols (y, X, use_bias[, variable_names])
```

## パラメータ

- `y`: 数値型の従属変数。

- `X`: 数値型の独立変数の配列。

- `use_bias`: 切片を使用するかどうかを示す定数ブール値。

- `variable_names` (オプション): レポート内の変数名を置き換えるための定数文字列。デフォルト値は '' です。

## 戻り値

以下の情報を含むレポート:
- 各独立変数の係数の推定値。
- 係数の推定値の標準誤差。
- 係数の推定値の t 統計量。
- t 統計量に対応する p 値。

## 使用上の注意

- `y` または `X` のいずれかの要素が NULL である行は無視されます。
- `X` の要素数はすべての行で同じでなければなりません。そうでない場合、クエリはエラーを返します。
- 入力行がない場合、関数は NULL を返します。

## 例

`testing_data` という名前のテーブルに次のデータがあるとします。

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

クエリ:

```SQL
SELECT ols(y, [x1, x2, x3], true) FROM testing_data;
```

結果:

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

```SQL
SELECT ols(y, [x1, x2, x3], true, "d,a,b,c") FROM testing_data;
```

結果:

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

`ols_train` は `ols` と同じモデルを当てはめ、レポートではなく、当てはめた係数を JSON で返します。

### 構文

```Haskell
ols_train (y, X, use_bias)
```

パラメータは `ols` と同じです。

### 戻り値

次のフィールドを持つ JSON オブジェクト:

- `name`: モデル名。`"ols"` です。
- `num_variables`: `X` の要素数。
- `use_bias`: モデルに切片があるかどうか。
- `coef`: 係数。`X` の要素の順に並びます。`use_bias` が `true` の場合、切片は最後の要素です。

モデルを当てはめるのに十分な行がない場合、オブジェクトには問題を説明する `Error` フィールドだけが含まれます。

### 例

```SQL
SELECT ols_train(y, [x1, x2, x3], true) FROM testing_data;
```

結果:

```Plain
{"coef": [0.47368421052612675, -2.2631578947368, 1.473684210526379, 6.0526315789474125], "name": "ols", "num_variables": 3, "use_bias": true}
```

## wls と wls_train

`wls` と `wls_train` は重み付き最小二乗法で線形モデルを当てはめます。それぞれ `ols` と `ols_train` と同じ形式のレポートと JSON オブジェクトを返します。重みが `w` の行は、その行を `w` 回繰り返した場合と同じ扱いになります。

### 構文

```Haskell
wls (y, X, weight, use_bias[, variable_names])
wls_train (y, X, weight, use_bias)
```

### パラメータ

- `weight`: 行の重み。DOUBLE 型です。負の値は指定できません。負の値の場合、クエリはエラーを返します。重みが NULL の行は無視されます。

その他のパラメータは `ols` と同じです。

### 例

`testing_data` に重み列 `w` を追加し、`id` が 1 から 6 の行に順に 1、2、1、2、1、2 の値を設定します。

```SQL
SELECT wls(y, [x1, x2, x3], w, true) FROM testing_data;
```

結果:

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
