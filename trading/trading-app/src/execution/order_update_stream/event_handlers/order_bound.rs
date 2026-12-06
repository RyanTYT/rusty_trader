use ibapi::orders::OrderBound;
use sqlx::PgPool;

use crate::database::{
    crud::CRUDTrait, db::DbTxn, models::AssetType,
    models_crud::open_orders::open_orders::OpenOrdersPrimaryKeys, tables::DbTables,
};

// pub fn on_order_bound(order_bound: &OrderBound) -> Result<(), String> {
//     todo!()
// }
pub async fn on_order_bound(pool: &PgPool, bound: &OrderBound) -> Result<(), String> {
    if bound.perm_id <= 0 {
        return Ok(());
    }

    let mut db = DbTxn::begin(pool).await.map_err(|e| format!("{e:?}"))?;
    for asset_type in [AssetType::Stock, AssetType::Option] {
        let optimistic = OpenOrdersPrimaryKeys::new(&asset_type, -1, bound.order_id);
        let Some(mut row) = db
            .open_orders(&asset_type)
            .read_for_update(&optimistic)
            .await
            .map_err(|e| format!("{e:?}"))?
        else {
            continue;
        };
        db.open_orders(&asset_type)
            .delete(&optimistic)
            .await
            .map_err(|e| format!("{e:?}"))?;

        row.with_order_perm_id(bound.perm_id);
        db.open_orders(&asset_type)
            .create_or_ignore(&row)
            .await
            .map_err(|e| format!("{e:?}"))?;
        db.commit().await.map_err(|e| format!("{e:?}"))?;
        return Ok(());
    }
    Ok(())
}
