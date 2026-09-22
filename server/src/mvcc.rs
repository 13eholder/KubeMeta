//! MVCC 执行与发布已解耦；State/Backend/LATEST_REVISION 只在本模块内
//! 可见，对上层只导出 MvccStateMachine（唯一 writer）与 MvccView（唯一读取出口）。

mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;
mod view;

pub(crate) use state_machine::MvccStateMachine;
pub(crate) use view::MvccView;
