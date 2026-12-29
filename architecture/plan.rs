//! A selected interface for local use or trusted transfer. Independent of
//! the mechanism that owns work, the TD processor and protocol vocabulary.
use crate::{Answers, Branch, Coordinate, Failure, FormOp, Role, linked};

/// This table encoding trades a fixed size for a limit on alternatives.
/// An absent bit alone cannot distinguish an error branch from no branch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Branches {
    len: u8,
    success: u32,
}

impl Branches {
    pub fn new(flags: impl IntoIterator<Item = bool>) -> Result<Self, Failure> {
        let mut table = Self::default();
        for flag in flags {
            if table.len == 32 {
                return Err(Failure::Capacity);
            }
            table.success |= (flag as u32) << table.len;
            table.len += 1;
        }
        Ok(table)
    }
    pub const fn empty() -> Self {
        Self { len: 0, success: 0 }
    }
    pub fn get(self, index: usize) -> Option<bool> {
        (index < usize::from(self.len)).then(|| self.success & (1 << index) != 0)
    }
}

/// A trusted projection of one admitted description. The generator emits
/// both slices together. Runtime checks cannot authenticate a supplied plan.
pub struct Plan<'a, C> {
    pub role: Role,
    pub declarations: &'a [FormOp<'a>],
    pub routes: &'a [Route<'a, C>],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Route<'a, C> {
    pub declaration: FormOp<'a>,
    pub answers: Answers,
    /// In order, derived from this Form alone. Code supplies the branch codecs.
    pub additional: Branches,
    /// Unit of a simple Property, when declared. Richer data, resources and
    /// source conventions must be part of the application agreement in Code.
    pub unit: Option<&'a str>,
    pub code: C,
}

impl<C> Plan<'_, C> {
    pub fn qualify(
        &self,
        role: Role,
        supports: impl Fn(&Route<'_, C>) -> bool,
        connects: impl Fn(&C, &C) -> bool,
    ) -> Result<(), Failure> {
        if role != self.role {
            return Err(Failure::Unsupported);
        }
        let declared = self.declarations.iter().copied();
        let routes = self.routes;
        for operation in declared.clone() {
            if (operation.op.target() == crate::Target::Thing) != operation.name.is_none() {
                return Err(Failure::InvalidDescription);
            }
            if !routes
                .iter()
                .any(|r| r.declaration.covers(&operation, role))
            {
                return Err(Failure::Unsupported);
            }
        }
        for (i, route) in routes.iter().enumerate() {
            let op = route.declaration.op;
            if !route.answers.possible(op)
                || !declared.clone().any(|op| op == route.declaration)
                || !supports(route)
            {
                return Err(Failure::Unsupported);
            }
            // Provision exactly one selected Consumer route per operation.
            if routes[..i]
                .iter()
                .any(|r| r.declaration.covers(&route.declaration, role))
            {
                return Err(Failure::Conflict);
            }
        }
        if !linked(
            routes.iter(),
            |r| r.declaration,
            |r| r.answers.continues(),
            |a, b| connects(&a.code, &b.code),
        ) {
            return Err(Failure::Unsupported);
        }
        Ok(())
    }
}

impl<C> Route<'_, C> {
    pub fn recognizes(&self, id: Coordinate) -> bool {
        self.declaration.form == id.form && id.branch.matches(|i| self.additional.get(i))
    }

    pub fn response(&self, additional: Option<usize>) -> Result<Coordinate, Failure> {
        Ok(Coordinate {
            form: self.declaration.form,
            branch: Branch::classify(additional, |i| self.additional.get(i))?,
        })
    }
}
