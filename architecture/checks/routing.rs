use super::*;

#[derive(Default)]
struct Facility {
    mask: usize,
    checks: AtomicUsize,
    live: Mutex<Vec<Arc<Ingress>>>,
}
impl Resolver for Facility {
    fn connects(&self, start: &PreparedForm, control: &PreparedForm) -> bool {
        self.checks.fetch_add(1, SeqCst);
        let row = usize::from(start.form().href() == "second");
        let column = usize::from(control.key().op == CancelAction);
        self.mask & (1 << (2 * row + column)) != 0
    }
}
struct Provider(Arc<Facility>, bool);
impl ServerBinding for Provider {
    fn qualify(
        self: Arc<Self>,
        _: &PreparedForm,
        _: &Offer,
    ) -> Result<Option<Arc<dyn ServerMethod>>> {
        Ok(Some(self))
    }
}
impl ServerMethod for Provider {
    fn answers(&self) -> Answers {
        if self.1 {
            Answers::Either
        } else {
            Answers::Finish
        }
    }
    fn resolver(&self) -> Option<Arc<dyn Resolver>> {
        Some(self.0.clone())
    }
    fn mount(&self, ingress: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>> {
        self.0.live.lock().unwrap().push(Arc::new(ingress));
        Box::pin(async { Ok(Box::new(Empty) as Box<dyn Mount>) })
    }
}
struct Empty;
impl Mount for Empty {}
#[derive(Default)]
struct Launch(AtomicUsize);
impl Behavior for Launch {
    fn answers(&self, p: &PreparedForm) -> Option<Answers> {
        Some(if p.key().op == InvokeAction {
            Answers::Continue
        } else {
            Answers::Finish
        })
    }
    fn handle<'a>(
        &'a self,
        _: &'a Peer,
        p: &'a PreparedForm,
        _: &'a Request,
        _: Options,
    ) -> BoxFuture<'a, Result<Handled>> {
        Box::pin(async {
            self.0.fetch_add(1, SeqCst);
            Ok(Handled::Accepted {
                acknowledgement: Reply {
                    response: p.response(None)?,
                    value: None,
                },
                job: None,
            })
        })
    }
}

#[test]
fn effect_only_after_a_compatible_mount_in_either_order() {
    let td = local(&[(action(), &[InvokeAction], "launch")]);
    for order in [vec![false, true], vec![true, false], vec![false]] {
        let terminal = Arc::<Facility>::default();
        let continuing = Arc::<Facility>::default();
        let mut builder = Builder::new(vec![]);
        for &supports in &order {
            let site = if supports { &continuing } else { &terminal };
            builder = builder.server(Provider(site.clone(), supports));
        }
        let station = builder.build();
        let effects = Arc::<Launch>::default();
        let exposure = run(station
            .producer()
            .unwrap()
            .expose(td.clone(), effects.clone()));
        assert!(terminal.live.lock().unwrap().is_empty());
        assert_eq!(effects.0.load(SeqCst), 0);
        if order.len() == 1 {
            assert!(matches!(exposure, Err(Failure::Unsupported)));
            continue;
        }
        let _exposure = exposure.unwrap();
        let route = continuing.live.lock().unwrap()[0].clone();
        let out = run(route.dispatch(
            peer(),
            Incoming::Start(Request::Invoke {
                action: "x".into(),
                input: None,
            }),
            options(),
            Box::new(Return),
        ));
        assert_eq!(effects.0.load(SeqCst), 1);
        assert!(out.is_ok());
    }
}

#[test]
fn impossible_family_fails_at_the_first_disconnected_row() {
    for count in [8, 12, 16, 20] {
        let site = Arc::<Facility>::default();
        let station = Builder::new(vec![])
            .selection_limit(128)
            .server(Provider(site.clone(), true))
            .server(Provider(site.clone(), true))
            .build();
        let mut rows: Vec<(Scope, &[Operation], &str)> =
            vec![(action(), &[InvokeAction], "invoke"); count - 1];
        rows.push((action(), &[QueryAction], "query"));
        let result = station
            .producer()
            .unwrap()
            .prepare(&local(&rows), Arc::new(Launch::default()));
        assert!(matches!(result, Err(Failure::Unsupported)));
        assert_eq!(site.checks.load(SeqCst), 4);
    }
}

#[test]
fn compare_two_resolvers_with_exhaustive_assignment() {
    let td = local(&[
        (action(), &[], "first"),
        (action(), &[], "second"),
        (action(), &[QueryAction], "query"),
        (action(), &[CancelAction], "cancel"),
    ]);
    for a in 0..16 {
        for b in 0..16 {
            // Two continuing starts must both connect to the single Query
            // and single Cancel. All four must use the same resolver.
            let possible = (0u8..16).any(|assignment| {
                (0..2).all(|i| {
                    (0..2).all(|j| {
                        let start = assignment >> i & 1;
                        let control = assignment >> (j + 2) & 1;
                        start == control && [a, b][start as usize] & (1 << (2 * i + j)) != 0
                    })
                })
            });
            let provider = |mask| {
                Provider(
                    Arc::new(Facility {
                        mask,
                        ..Default::default()
                    }),
                    true,
                )
            };
            let station = Builder::new(vec![])
                .server(provider(a))
                .server(provider(b))
                .build();
            let result = station
                .producer()
                .unwrap()
                .prepare(&td, Arc::new(Launch::default()));
            if possible {
                assert!(result.is_ok());
            } else {
                assert!(matches!(result, Err(Failure::Unsupported)));
            }
        }
    }
}
