---
displayed_sidebar: "docs"
description: "ols fits a linear regression model by ordinary least squares and returns a report of the fit."
products: [oss, enterprise, cloud, anywhere]
---

# ols

## Description

The `ols` function performs an Ordinary Least Squares (OLS) regression analysis on the input data. It estimates the coefficients of a linear regression model and provides related statistical information.

## Syntax

```Haskell
ols (y, X, use_bias[, variable_names])
```

## Parameters

- `y`: The dependent variable of numeric types.

- `X`: A array of the independent variables of numeric types.

- `use_bias`: A const boolean value indicating whether to use bias.

- `variable_names` (optional): A const string value indicating whether to replace variable names in the report. The default value is ''.

## Return value

A report containing the following information:
- The coefficient estimates for each independent variable.
- The standard errors of the coefficient estimates.
- The t-statistics for the coefficient estimates.
- The p-values associated with the t-statistics.

## Usage notes

- This function ignores rows in which `y` or any element of `X` is NULL.
- `X` must have the same number of elements in every row. Otherwise, the query returns an error.
- If there is no input row, the function returns NULL.

## Examples

Suppose there is a table named `testing_data` with the following data.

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

Query:

```SQL
SELECT ols(y, [x1, x2, x3], true) FROM testing_data;
```

Result:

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

Result:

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

`ols_train` fits the same model as `ols` and returns the fitted coefficients as JSON instead of a report.

### Syntax

```Haskell
ols_train (y, X, use_bias)
```

The parameters are the same as those of `ols`.

### Return value

A JSON object with the following fields:

- `name`: The model, `"ols"`.
- `num_variables`: The number of elements in `X`.
- `use_bias`: Whether the model has an intercept.
- `coef`: The coefficients, in the order of the elements in `X`. If `use_bias` is `true`, the intercept is the last element.

If there are not enough rows to fit the model, the object has a single `Error` field that describes the problem.

### Examples

```SQL
SELECT ols_train(y, [x1, x2, x3], true) FROM testing_data;
```

Result:

```Plain
{"coef": [0.47368421052612675, -2.2631578947368, 1.473684210526379, 6.0526315789474125], "name": "ols", "num_variables": 3, "use_bias": true}
```

## wls and wls_train

`wls` and `wls_train` fit a linear model by weighted least squares. They return the same report and JSON object as `ols` and `ols_train`. A row with weight `w` counts as much as `w` copies of the row.

### Syntax

```Haskell
wls (y, X, weight, use_bias[, variable_names])
wls_train (y, X, weight, use_bias)
```

### Parameters

- `weight`: The weight of the row, of the DOUBLE type. It must not be negative. Otherwise, the query returns an error. Rows whose weight is NULL are ignored.

The other parameters are the same as those of `ols`.

### Examples

Add a weight column `w` to `testing_data` with the values 1, 2, 1, 2, 1, 2 for the rows with `id` 1 to 6.

```SQL
SELECT wls(y, [x1, x2, x3], w, true) FROM testing_data;
```

Result:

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
